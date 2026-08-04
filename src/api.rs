use std::{thread, time::Duration};

use anyhow::{Context, Result};
use chrono::{DateTime, FixedOffset, SecondsFormat, Utc};
use reqwest::{
    StatusCode,
    blocking::{Client, RequestBuilder},
    header::RETRY_AFTER,
};
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

const BASE_URI: &str = "https://api.weather.gc.ca/collections/hydrometric-realtime/items";
const RETRY_DELAYS: [Duration; 2] = [Duration::from_secs(1), Duration::from_secs(2)];

#[derive(Debug)]
pub struct FetchResponse {
    pub body: Vec<u8>,
    pub status: u16,
}

#[derive(Debug, Serialize)]
pub struct HydrometricQuery {
    f: &'static str,
    lang: &'static str,

    #[serde(rename = "skipGeometry")]
    skip_geometry: bool,
    limit: u16,
    sortby: &'static str,

    #[serde(rename = "PROV_TERR_STATE_LOC")]
    province: &'static str,

    #[serde(skip_serializing_if = "Option::is_none")]
    datetime: Option<String>,
}

impl HydrometricQuery {
    pub fn since(start: Option<DateTime<Utc>>) -> Self {
        Self {
            f: "json",
            lang: "en-CA",
            skip_geometry: false,
            limit: 10000,
            sortby: "-DATETIME",
            province: "MB",
            datetime: start
                .map(|value| format!("{}/..", value.to_rfc3339_opts(SecondsFormat::Secs, true))),
        }
    }
}

#[derive(Debug, Deserialize)]
pub struct HydrometricResponse {
    pub features: Vec<Feature>,
    pub links: Vec<Link>,
    #[serde(rename = "numberMatched")]
    pub number_matched: usize,
    #[serde(rename = "numberReturned")]
    pub number_returned: usize,
}

impl HydrometricResponse {
    pub fn next_url(&self) -> Option<&str> {
        self.links
            .iter()
            .find(|link| link.rel == "next")
            .map(|link| link.href.as_str())
    }
}

#[derive(Debug, Deserialize)]
pub struct Link {
    pub href: String,
    pub rel: String,
}

#[derive(Debug, Deserialize)]
pub struct Feature {
    pub geometry: Geometry,
    pub properties: StationReading,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub struct StationReading {
    pub identifier: String,
    pub station_number: String,
    pub station_name: String,
    pub datetime: DateTime<Utc>,
    pub datetime_lst: DateTime<FixedOffset>,
    pub level: Option<f64>,
    pub discharge: Option<f64>,
    pub prov_terr_state_loc: String,
}

#[derive(Debug, Deserialize)]
pub struct Geometry {
    pub coordinates: [f64; 2],
}

pub fn build_client() -> Result<Client> {
    Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .timeout(Duration::from_secs(60))
        .user_agent(concat!("prairie-watch/", env!("CARGO_PKG_VERSION")))
        .build()
        .context("failed to build HTTP client")
}

fn retry_delay(response: &reqwest::blocking::Response, fallback: Duration) -> Duration {
    response
        .headers()
        .get(RETRY_AFTER)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.parse::<u64>().ok())
        .map(|seconds| Duration::from_secs(seconds.min(60)))
        .unwrap_or(fallback)
}

fn fetch_with_retry(request: RequestBuilder, delays: &[Duration]) -> Result<FetchResponse> {
    let url = request
        .try_clone()
        .context("request body cannot be retried")?
        .build()?
        .url()
        .clone();

    for attempt in 0..=delays.len() {
        let started = std::time::Instant::now();
        match request
            .try_clone()
            .context("request body cannot be retried")?
            .send()
        {
            Ok(response) => {
                let status = response.status();
                if status.is_success() {
                    match response.bytes() {
                        Ok(body) => {
                            info!(
                                event = "api_request",
                                url = %url,
                                attempt = attempt + 1,
                                status = status.as_u16(),
                                duration_ms = started.elapsed().as_millis(),
                                "API request completed"
                            );
                            return Ok(FetchResponse {
                                body: body.to_vec(),
                                status: status.as_u16(),
                            });
                        }
                        Err(error) if attempt < delays.len() => {
                            warn!(
                                event = "api_retry",
                                url = %url,
                                attempt = attempt + 1,
                                error = %error,
                                duration_ms = started.elapsed().as_millis(),
                                "Response body failed; retrying"
                            );
                        }
                        Err(error) => return Err(error).context("failed to read response body"),
                    }
                } else {
                    let retryable =
                        status == StatusCode::TOO_MANY_REQUESTS || status.is_server_error();
                    if retryable && attempt < delays.len() {
                        let delay = retry_delay(&response, delays[attempt]);
                        warn!(
                            event = "api_retry",
                            url = %url,
                            attempt = attempt + 1,
                            status = status.as_u16(),
                            duration_ms = started.elapsed().as_millis(),
                            delay_ms = delay.as_millis(),
                            "Temporary API response; retrying"
                        );
                        thread::sleep(delay);
                        continue;
                    }
                    return Err(response.error_for_status().expect_err("non-success status"))
                        .with_context(|| format!("API returned {status} for {url}"));
                }
            }
            Err(error) if attempt < delays.len() => {
                warn!(
                    event = "api_retry",
                    url = %url,
                    attempt = attempt + 1,
                    error = %error,
                    duration_ms = started.elapsed().as_millis(),
                    delay_ms = delays[attempt].as_millis(),
                    "API request failed; retrying"
                );
            }
            Err(error) => return Err(error).with_context(|| format!("request failed for {url}")),
        }

        thread::sleep(delays[attempt]);
    }

    unreachable!("retry loop always returns")
}

pub fn fetch_raw_response(client: &Client, query: &HydrometricQuery) -> Result<FetchResponse> {
    fetch_with_retry(client.get(BASE_URI).query(query), &RETRY_DELAYS)
}

pub fn fetch_url(client: &Client, url: &str) -> Result<FetchResponse> {
    fetch_with_retry(client.get(url), &RETRY_DELAYS)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::{
        io::{Read, Write},
        net::TcpListener,
        sync::{
            Arc,
            atomic::{AtomicUsize, Ordering},
        },
    };

    fn server(statuses: &[u16]) -> (String, Arc<AtomicUsize>, std::thread::JoinHandle<()>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let address = listener.local_addr().unwrap();
        let statuses = statuses.to_vec();
        let requests = Arc::new(AtomicUsize::new(0));
        let request_count = Arc::clone(&requests);
        let handle = std::thread::spawn(move || {
            for status in statuses {
                let (mut stream, _) = listener.accept().unwrap();
                let mut request = [0; 1024];
                stream.read(&mut request).unwrap();
                request_count.fetch_add(1, Ordering::SeqCst);
                let body = if status == 200 { "ok" } else { "error" };
                write!(
                    stream,
                    "HTTP/1.1 {status} Test\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                    body.len()
                )
                .unwrap();
            }
        });
        (format!("http://{address}"), requests, handle)
    }

    #[test]
    fn adds_datetime_filter_when_watermark_exists() {
        let start = "2026-07-31T18:00:00Z".parse().unwrap();
        let request = Client::new()
            .get(BASE_URI)
            .query(&HydrometricQuery::since(Some(start)))
            .build()
            .unwrap();

        assert!(
            request
                .url()
                .query_pairs()
                .any(|(name, value)| name == "datetime" && value == "2026-07-31T18:00:00Z/..")
        );
    }

    #[test]
    fn retries_temporary_response() {
        let (url, requests, handle) = server(&[500, 200]);
        let response = fetch_with_retry(Client::new().get(url), &[Duration::ZERO]).unwrap();
        handle.join().unwrap();

        assert_eq!(response.status, 200);
        assert_eq!(response.body, b"ok");
        assert_eq!(requests.load(Ordering::SeqCst), 2);
    }

    #[test]
    fn does_not_retry_permanent_response() {
        let (url, requests, handle) = server(&[400]);
        let error = fetch_with_retry(Client::new().get(url), &[Duration::ZERO, Duration::ZERO])
            .unwrap_err();
        handle.join().unwrap();

        assert!(error.to_string().contains("400 Bad Request"));
        assert_eq!(requests.load(Ordering::SeqCst), 1);
    }
}
