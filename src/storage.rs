use std::{
    collections::{BTreeMap, HashSet},
    fs::{File, OpenOptions, read_dir},
    io::Write,
    path::{Path, PathBuf},
    sync::Arc,
};

use anyhow::{Context, Result};
use arrow_array::{ArrayRef, Float64Array, RecordBatch, StringArray, TimestampMillisecondArray};
use chrono::{DateTime, Utc};
use parquet::arrow::{ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder};

use crate::observation::Observation;

fn save_raw_response_to(root: &Path, body: &[u8], collected_at: DateTime<Utc>) -> Result<PathBuf> {
    let directory = root
        .join(format!("ingestion_date={}", collected_at.format("%F")))
        .join(format!("hour={}", collected_at.format("%H")));
    std::fs::create_dir_all(&directory)?;

    let path = directory.join(format!(
        "hydrometric-{}.json",
        collected_at.format("%Y%m%dT%H%M%S%.9fZ")
    ));
    let mut file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&path)?;
    file.write_all(body)?;
    file.flush()?;

    Ok(path)
}

pub fn save_raw_response(body: &[u8], collected_at: DateTime<Utc>) -> Result<PathBuf> {
    save_raw_response_to(Path::new("data/raw"), body, collected_at)
}

fn observation_batch(observations: &[&Observation]) -> Result<RecordBatch> {
    // id
    let observation_ids: ArrayRef = Arc::new(StringArray::from_iter_values(
        observations
            .iter()
            .map(|observation| observation.observation_id.as_str()),
    ));

    // station_number
    let station_numbers: ArrayRef = Arc::new(StringArray::from_iter_values(
        observations
            .iter()
            .map(|observation| observation.station_number.as_str()),
    ));

    // station_names
    let station_names: ArrayRef = Arc::new(StringArray::from_iter_values(
        observations
            .iter()
            .map(|observation| observation.station_name.as_str()),
    ));

    // provinces
    let provinces: ArrayRef = Arc::new(StringArray::from_iter_values(
        observations
            .iter()
            .map(|observation| observation.province.as_str()),
    ));

    // observed_at
    let observed_at: ArrayRef = Arc::new(
        TimestampMillisecondArray::from_iter_values(
            observations
                .iter()
                .map(|observation| observation.observed_at.timestamp_millis()),
        )
        .with_timezone_utc(),
    );

    // observed_at (local time)
    let observed_at_local: ArrayRef = Arc::new(StringArray::from_iter_values(
        observations
            .iter()
            .map(|observation| observation.observed_at_local.to_rfc3339()),
    ));

    // water level
    let water_levels: ArrayRef = Arc::new(Float64Array::from(
        observations
            .iter()
            .map(|observation| observation.water_level)
            .collect::<Vec<_>>(),
    ));

    // discharge
    let discharges: ArrayRef = Arc::new(Float64Array::from(
        observations
            .iter()
            .map(|observation| observation.discharge)
            .collect::<Vec<_>>(),
    ));

    // longitudes
    let longitudes: ArrayRef = Arc::new(Float64Array::from_iter_values(
        observations.iter().map(|observation| observation.longitude),
    ));

    // latitudes
    let latitudes: ArrayRef = Arc::new(Float64Array::from_iter_values(
        observations.iter().map(|observation| observation.latitude),
    ));

    // time of observation
    let collected_at: ArrayRef = Arc::new(
        TimestampMillisecondArray::from_iter_values(
            observations
                .iter()
                .map(|observation| observation.collected_at.timestamp_millis()),
        )
        .with_timezone_utc(),
    );

    Ok(RecordBatch::try_from_iter_with_nullable(vec![
        ("observation_id", observation_ids, false),
        ("station_number", station_numbers, false),
        ("station_name", station_names, false),
        ("province", provinces, false),
        ("observed_at", observed_at, false),
        ("observed_at_local", observed_at_local, false),
        ("water_level", water_levels, true),
        ("discharge", discharges, true),
        ("longitude", longitudes, false),
        ("latitude", latitudes, false),
        ("collected_at", collected_at, false),
    ])?)
}

fn existing_ids(directory: &Path) -> Result<HashSet<String>> {
    let mut ids = HashSet::new();

    if !directory.exists() {
        return Ok(ids);
    }

    for entry in read_dir(directory)? {
        let path = entry?.path();

        if path.extension().and_then(|value| value.to_str()) != Some("parquet") {
            continue;
        }

        let reader = ParquetRecordBatchReaderBuilder::try_new(File::open(path)?)?.build()?;

        for batch in reader {
            let batch = batch?;

            let column = batch
                .column_by_name("observation_id")
                .context("Parquet file is missing observation_id")?;

            let identifiers = column
                .as_any()
                .downcast_ref::<StringArray>()
                .context("observation_id is not a string column")?;

            ids.extend(identifiers.iter().flatten().map(str::to_owned));
        }
    }

    Ok(ids)
}

fn write_batch(path: &Path, batch: &RecordBatch) -> Result<()> {
    let temporary_path = path.with_extension("parquet.part");
    let file = OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(&temporary_path)?;
    let mut writer = ArrowWriter::try_new(file, batch.schema(), None)?;
    writer.write(batch)?;
    writer.close()?;
    std::fs::rename(temporary_path, path)?;

    Ok(())
}

fn save_observations_to(
    root: &Path,
    observations: &[Observation],
) -> Result<(Vec<PathBuf>, usize)> {
    let mut partitions = BTreeMap::new();
    for observation in observations {
        partitions
            .entry(observation.observed_at.date_naive())
            .or_insert_with(Vec::new)
            .push(observation);
    }

    let mut paths = Vec::new();
    let mut stored_count = 0;
    for (date, observations) in partitions {
        let directory = root
            .join(format!("year={}", date.format("%Y")))
            .join(format!("month={}", date.format("%m")))
            .join(format!("day={}", date.format("%d")));
        std::fs::create_dir_all(&directory)?;

        let mut seen = existing_ids(&directory)?;
        let new_observations = observations
            .into_iter()
            .filter(|observation| seen.insert(observation.observation_id.clone()))
            .collect::<Vec<_>>();
        if new_observations.is_empty() {
            continue;
        }

        let path = directory.join(format!(
            "part-{}.parquet",
            new_observations[0]
                .collected_at
                .format("%Y%m%dT%H%M%S%.9fZ")
        ));
        write_batch(&path, &observation_batch(&new_observations)?)?;
        stored_count += new_observations.len();
        paths.push(path);
    }

    Ok((paths, stored_count))
}

pub fn save_observations(observations: &[Observation]) -> Result<(Vec<PathBuf>, usize)> {
    save_observations_to(Path::new("data/processed/observations"), observations)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::HydrometricResponse;

    #[test]
    fn deduplicates_across_runs() -> Result<()> {
        let response: HydrometricResponse =
            serde_json::from_str(include_str!("../data/sample/test_response_05KJ001"))?;
        let collected_at = "2026-07-28T15:00:00Z".parse()?;
        let observations: Vec<_> = response
            .features
            .into_iter()
            .map(|feature| feature.into_observation(collected_at))
            .collect();
        let root = std::env::temp_dir().join(format!(
            "prairie-watch-{}-{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap()
        ));

        let (first_paths, first_count) = save_observations_to(&root, &observations)?;
        let (second_paths, second_count) = save_observations_to(&root, &observations)?;
        let mut reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(&first_paths[0])?)?.build()?;
        let saved = reader.next().expect("one record batch")?;
        std::fs::remove_dir_all(root)?;

        assert_eq!(first_count, 4);
        assert_eq!(first_paths.len(), 1);
        assert_eq!(second_count, 0);
        assert!(second_paths.is_empty());
        assert_eq!(saved.num_rows(), 4);
        assert!(
            first_paths[0]
                .to_string_lossy()
                .contains("year=2020/month=07/day=28")
        );
        assert_eq!(saved.schema().field(8).name(), "longitude");
        assert_eq!(saved.schema().field(9).name(), "latitude");

        Ok(())
    }

    #[test]
    fn saves_exact_raw_body_without_overwriting() -> Result<()> {
        let root = std::env::temp_dir().join(format!(
            "prairie-watch-raw-{}-{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap()
        ));
        let collected_at = "2026-07-31T18:05:06.123456789Z".parse()?;
        let body = br#"{"unchanged":true}"#;

        let path = save_raw_response_to(&root, body, collected_at)?;
        assert_eq!(std::fs::read(&path)?, body);
        assert!(
            path.to_string_lossy()
                .contains("ingestion_date=2026-07-31/hour=18")
        );
        assert!(save_raw_response_to(&root, body, collected_at).is_err());

        std::fs::remove_dir_all(root)?;
        Ok(())
    }
}
