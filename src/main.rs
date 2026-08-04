use std::{
    collections::HashSet,
    env,
    process::ExitCode,
    thread,
    time::{Duration, Instant},
};

use anyhow::{Context, Result, bail};
use api::{HydrometricQuery, HydrometricResponse, build_client, fetch_raw_response, fetch_url};
use chrono::{TimeDelta, Utc};
use observation::Observation;
use state::{PipelineState, load_state, save_state};
use storage::{save_observations, save_raw_response};
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

mod api;
mod observation;
mod state;
mod storage;

fn execute() -> Result<()> {
    let started_at = Utc::now();
    let timer = Instant::now();
    info!(event = "collection_start", started_at = %started_at, "Collection started");

    let client = build_client()?;
    let previous_state = load_state()?;
    let mut latest_observation = previous_state
        .as_ref()
        .and_then(|state| state.latest_observation);
    let query_start = latest_observation.map(|value| value - TimeDelta::minutes(15));
    match query_start {
        Some(start) => {
            info!(event = "watermark_loaded", query_start = %start, "Using saved watermark")
        }
        None => info!(
            event = "watermark_missing",
            "Collecting the full available history"
        ),
    }
    let mut fetched = fetch_raw_response(&client, &HydrometricQuery::since(query_start))?;
    let mut seen_next_urls = HashSet::new();
    let mut stations = HashSet::new();
    let mut page_count = 0;
    let mut number_matched = 0;
    let mut total_returned = 0;
    let mut total_valid = 0;
    let mut total_invalid = 0;
    let mut total_duplicates = 0;
    let mut total_stored = 0;

    loop {
        let page_timer = Instant::now();
        page_count += 1;
        let collected_at = Utc::now();
        let raw_path = save_raw_response(&fetched.body, collected_at)?;
        let response: HydrometricResponse = serde_json::from_slice(&fetched.body)
            .with_context(|| format!("invalid API JSON saved at {}", raw_path.display()))?;
        if page_count == 1 {
            number_matched = response.number_matched;
        }
        let next_url = response.next_url().map(str::to_owned);
        let number_returned = response.number_returned;
        let observations: Vec<Observation> = response
            .features
            .into_iter()
            .map(|feature| feature.into_observation(collected_at))
            .collect();
        let (valid, invalid): (Vec<_>, Vec<_>) = observations
            .into_iter()
            .partition(|observation| observation.validate().is_empty());
        let valid_count = valid.len();
        latest_observation =
            latest_observation.max(valid.iter().map(|item| item.observed_at).max());
        stations.extend(valid.iter().map(|item| item.station_number.clone()));
        let (parquet_paths, stored_count) = save_observations(&valid)?;
        let duplicate_count = valid_count - stored_count;

        total_returned += number_returned;
        total_valid += valid_count;
        total_invalid += invalid.len();
        total_duplicates += duplicate_count;
        total_stored += stored_count;

        info!(
            event = "page_processed",
            page = page_count,
            returned = number_returned,
            valid = valid_count,
            invalid = invalid.len(),
            duplicates = duplicate_count,
            stored = stored_count,
            processing_ms = page_timer.elapsed().as_millis(),
            raw_path = %raw_path.display(),
            "Page processed"
        );
        for path in parquet_paths {
            info!(event = "parquet_written", path = %path.display(), "Parquet file written");
        }

        let Some(next_url) = next_url else {
            break;
        };
        if !seen_next_urls.insert(next_url.clone()) {
            bail!("API returned the same next-page URL twice: {next_url}");
        }
        fetched = fetch_url(&client, &next_url)?;
    }

    let completed_at = Utc::now();
    save_state(&PipelineState {
        last_successful_collection: completed_at,
        latest_observation,
        last_api_request_status: fetched.status,
        last_successful_page: page_count,
        last_state_update: completed_at,
    })?;

    info!(
        event = "collection_complete",
        completed_at = %completed_at,
        duration_ms = timer.elapsed().as_millis(),
        pages = page_count,
        matched = number_matched,
        returned = total_returned,
        valid = total_valid,
        invalid = total_invalid,
        duplicates = total_duplicates,
        stored = total_stored,
        stations = stations.len(),
        latest_observation = ?latest_observation,
        "Collection completed"
    );

    Ok(())
}

fn parse_poll_interval(value: Option<&str>) -> Result<Option<Duration>> {
    let Some(value) = value else {
        return Ok(None);
    };
    let seconds = value
        .parse::<u64>()
        .context("POLL_INTERVAL_SECONDS must be a positive whole number")?;
    if seconds == 0 {
        bail!("POLL_INTERVAL_SECONDS must be greater than zero");
    }
    Ok(Some(Duration::from_secs(seconds)))
}

fn poll_interval() -> Result<Option<Duration>> {
    match env::var("POLL_INTERVAL_SECONDS") {
        Ok(value) => parse_poll_interval(Some(&value)),
        Err(env::VarError::NotPresent) => parse_poll_interval(None),
        Err(env::VarError::NotUnicode(_)) => bail!("POLL_INTERVAL_SECONDS is not valid text"),
    }
}

fn run() -> Result<()> {
    let interval = poll_interval()?;
    loop {
        if let Err(error) = execute() {
            if interval.is_none() {
                return Err(error);
            }
            error!(event = "collection_failed", error = %error, "Collection failed");
        }

        let Some(interval) = interval else {
            return Ok(());
        };
        info!(
            event = "poll_wait",
            seconds = interval.as_secs(),
            "Waiting for next collection"
        );
        thread::sleep(interval);
    }
}

fn main() -> ExitCode {
    tracing_subscriber::fmt()
        .json()
        .with_ansi(false)
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();
    match run() {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            error!(event = "pipeline_failed", error = %error, "Pipeline stopped");
            ExitCode::FAILURE
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_optional_poll_interval() {
        assert_eq!(parse_poll_interval(None).unwrap(), None);
        assert_eq!(
            parse_poll_interval(Some("300")).unwrap(),
            Some(Duration::from_secs(300))
        );
        assert!(parse_poll_interval(Some("0")).is_err());
        assert!(parse_poll_interval(Some("soon")).is_err());
    }
}
