use std::{
    fs::{File, OpenOptions},
    io::{ErrorKind, Write},
    path::{Path, PathBuf},
};

use anyhow::Result;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};

const STATE_PATH: &str = "data/state.json";

#[derive(Debug, PartialEq, Deserialize, Serialize)]
pub struct PipelineState {
    pub last_successful_collection: DateTime<Utc>,
    pub latest_observation: Option<DateTime<Utc>>,
    pub last_api_request_status: u16,
    pub last_successful_page: usize,
    pub last_state_update: DateTime<Utc>,
}

fn load_from(path: &Path) -> Result<Option<PipelineState>> {
    match File::open(path) {
        Ok(file) => Ok(Some(serde_json::from_reader(file)?)),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn save_to(path: &Path, state: &PipelineState) -> Result<()> {
    if let Some(directory) = path.parent() {
        std::fs::create_dir_all(directory)?;
    }

    let temporary_path = PathBuf::from(format!("{}.tmp", path.display()));
    let mut file = OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&temporary_path)?;
    serde_json::to_writer_pretty(&mut file, state)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    std::fs::rename(temporary_path, path)?;

    Ok(())
}

pub fn load_state() -> Result<Option<PipelineState>> {
    load_from(Path::new(STATE_PATH))
}

pub fn save_state(state: &PipelineState) -> Result<()> {
    save_to(Path::new(STATE_PATH), state)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn saves_and_replaces_state() -> Result<()> {
        let directory = std::env::temp_dir().join(format!(
            "prairie-watch-state-{}-{}",
            std::process::id(),
            Utc::now().timestamp_nanos_opt().unwrap()
        ));
        let path = directory.join("state.json");
        let first_time = "2026-07-31T18:00:00Z".parse()?;
        let second_time = "2026-07-31T18:05:00Z".parse()?;
        let first = PipelineState {
            last_successful_collection: first_time,
            latest_observation: Some(first_time),
            last_api_request_status: 200,
            last_successful_page: 1,
            last_state_update: first_time,
        };
        let second = PipelineState {
            last_successful_collection: second_time,
            latest_observation: Some(second_time),
            last_api_request_status: 200,
            last_successful_page: 2,
            last_state_update: second_time,
        };

        assert_eq!(load_from(&path)?, None);
        save_to(&path, &first)?;
        save_to(&path, &second)?;
        assert_eq!(load_from(&path)?, Some(second));

        std::fs::remove_dir_all(directory)?;
        Ok(())
    }
}
