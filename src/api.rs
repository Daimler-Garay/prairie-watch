use chrono::{DateTime, FixedOffset, Utc};
use reqwest::blocking::{Client, RequestBuilder};
use serde::{Deserialize, Serialize};

const BASE_URI: &str = "https://api.weather.gc.ca/collections/hydrometric-realtime/items";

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
}

impl Default for HydrometricQuery {
    fn default() -> Self {
        Self {
            f: "json",
            lang: "en-CA",
            skip_geometry: false,
            limit: 500,
            sortby: "-DATETIME",
            province: "MB",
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

fn fetch(request: RequestBuilder) -> Result<Vec<u8>, reqwest::Error> {
    Ok(request.send()?.error_for_status()?.bytes()?.to_vec())
}

pub fn fetch_raw_response(
    client: &Client,
    query: &HydrometricQuery,
) -> Result<Vec<u8>, reqwest::Error> {
    fetch(client.get(BASE_URI).query(query))
}

pub fn fetch_url(client: &Client, url: &str) -> Result<Vec<u8>, reqwest::Error> {
    fetch(client.get(url))
}
