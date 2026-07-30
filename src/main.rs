use std::collections::HashSet;

use anyhow::{Result, bail};
use api::{HydrometricQuery, HydrometricResponse, fetch_raw_response, fetch_url};
use chrono::Utc;
use observation::Observation;
use reqwest::blocking::Client;
use storage::{save_observations, save_raw_response};

mod api;
mod observation;
mod storage;

fn execute() -> Result<()> {
    let client = Client::new();
    let mut raw_response = fetch_raw_response(&client, &HydrometricQuery::default())?;
    let mut seen_next_urls = HashSet::new();
    let mut page_count = 0;
    let mut number_matched = 0;
    let mut total_returned = 0;
    let mut total_valid = 0;
    let mut total_invalid = 0;
    let mut total_stored = 0;

    loop {
        page_count += 1;
        let collected_at = Utc::now();
        let raw_path = save_raw_response(&raw_response, collected_at)?;
        let response: HydrometricResponse = serde_json::from_slice(&raw_response)?;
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
        let (parquet_paths, stored_count) = save_observations(&valid)?;

        total_returned += number_returned;
        total_valid += valid_count;
        total_invalid += invalid.len();
        total_stored += stored_count;

        println!(
            "Page {page_count}: returned={number_returned}, valid={valid_count}, \
             invalid={}, stored={stored_count}",
            invalid.len()
        );
        println!("Raw response: {}", raw_path.display());
        for path in parquet_paths {
            println!("Processed observations: {}", path.display());
        }

        let Some(next_url) = next_url else {
            break;
        };
        if !seen_next_urls.insert(next_url.clone()) {
            bail!("API returned the same next-page URL twice: {next_url}");
        }
        raw_response = fetch_url(&client, &next_url)?;
    }

    println!("Pages: {page_count}");
    println!("Matched: {number_matched}");
    println!("Returned: {total_returned}");
    println!("Valid: {total_valid}");
    println!("Invalid: {total_invalid}");
    println!("Stored: {total_stored}");

    Ok(())
}

fn main() -> Result<()> {
    execute()
}
