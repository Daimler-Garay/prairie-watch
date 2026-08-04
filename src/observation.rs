use crate::api::Feature;

use chrono::{DateTime, FixedOffset, TimeDelta, Utc};

#[derive(Debug, Clone)]
pub struct Observation {
    pub observation_id: String,
    pub station_number: String,
    pub station_name: String,
    pub province: String,
    pub observed_at: DateTime<Utc>,
    pub observed_at_local: DateTime<FixedOffset>,
    pub water_level: Option<f64>,
    pub discharge: Option<f64>,
    pub longitude: f64,
    pub latitude: f64,
    // represents when the observations were polled
    pub collected_at: DateTime<Utc>,
}

impl Observation {
    pub fn validate(&self) -> Vec<ValidationError> {
        let mut errors = Vec::new();

        for (name, value) in [
            ("observation_id", self.observation_id.as_str()),
            ("station_number", self.station_number.as_str()),
            ("station_name", self.station_name.as_str()),
        ] {
            if value.trim().is_empty() {
                errors.push(ValidationError::MissingField(name));
            }
        }
        if self.province != "MB" {
            errors.push(ValidationError::InvalidProvince(self.province.clone()));
        }
        if !(-180.0..=180.0).contains(&self.longitude) {
            errors.push(ValidationError::InvalidLongitude(self.longitude));
        }
        if !(-90.0..=90.0).contains(&self.latitude) {
            errors.push(ValidationError::InvalidLatitude(self.latitude));
        }
        if self.water_level.is_some_and(|value| !value.is_finite()) {
            errors.push(ValidationError::NonFiniteWaterLevel);
        }
        if self.discharge.is_some_and(|value| !value.is_finite()) {
            errors.push(ValidationError::NonFiniteDischarge);
        }
        if self.observed_at > Utc::now() + TimeDelta::minutes(15) {
            errors.push(ValidationError::FutureTimestamp(self.observed_at));
        }

        errors
    }
}

#[derive(Debug, PartialEq)]
pub enum ValidationError {
    MissingField(&'static str),
    InvalidProvince(String),
    InvalidLongitude(f64),
    InvalidLatitude(f64),
    NonFiniteWaterLevel,
    NonFiniteDischarge,
    FutureTimestamp(DateTime<Utc>),
}

impl Feature {
    pub fn into_observation(self, collected_at: DateTime<Utc>) -> Observation {
        let [longitude, latitude] = self.geometry.coordinates;
        let p = self.properties;
        Observation {
            observation_id: p.identifier,
            station_number: p.station_number,
            station_name: p.station_name,
            province: p.prov_terr_state_loc,
            observed_at: p.datetime,
            observed_at_local: p.datetime_lst,
            water_level: p.level,
            discharge: p.discharge,
            longitude,
            latitude,
            collected_at,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::api::HydrometricResponse;

    #[test]
    fn parses_normalizes_and_validates_fixture() {
        let response: HydrometricResponse =
            serde_json::from_str(include_str!("../data/sample/test_response_05KJ001")).unwrap();

        assert_eq!(response.number_returned, 5);
        assert_eq!(
            response.next_url(),
            Some("https://api.weather.gc.ca/next-page")
        );

        let collected_at = "2026-07-28T15:00:00Z".parse().unwrap();
        let mut observations: Vec<_> = response
            .features
            .into_iter()
            .map(|feature| feature.into_observation(collected_at))
            .collect();

        assert!(
            observations
                .iter()
                .all(|item| item.collected_at == collected_at)
        );
        assert_eq!(observations[0].observation_id, "both");
        assert_eq!(
            observations[0].observed_at,
            "2020-07-28T14:00:00Z".parse::<DateTime<Utc>>().unwrap()
        );
        assert_eq!(
            observations[0].observed_at_local.offset().local_minus_utc(),
            -18_000
        );
        assert_eq!(
            (observations[0].longitude, observations[0].latitude),
            (-98.0, 50.0)
        );
        assert!(observations.iter().all(|item| item.validate().is_empty()));
        assert!(
            observations
                .iter()
                .any(|item| item.water_level.is_some() && item.discharge.is_none())
        );
        assert!(
            observations
                .iter()
                .any(|item| item.water_level.is_none() && item.discharge.is_some())
        );
        assert!(
            observations
                .iter()
                .any(|item| item.water_level.is_none() && item.discharge.is_none())
        );

        observations[0].province = "SK".to_owned();
        observations[0].observation_id = " ".to_owned();
        observations[0].station_number.clear();
        observations[0].station_name.clear();
        observations[0].longitude = 181.0;
        observations[0].latitude = -91.0;
        observations[0].water_level = Some(f64::NAN);
        observations[0].discharge = Some(f64::INFINITY);
        let future = Utc::now() + TimeDelta::hours(1);
        observations[0].observed_at = future;
        assert_eq!(
            observations[0].validate(),
            vec![
                ValidationError::MissingField("observation_id"),
                ValidationError::MissingField("station_number"),
                ValidationError::MissingField("station_name"),
                ValidationError::InvalidProvince("SK".to_owned()),
                ValidationError::InvalidLongitude(181.0),
                ValidationError::InvalidLatitude(-91.0),
                ValidationError::NonFiniteWaterLevel,
                ValidationError::NonFiniteDischarge,
                ValidationError::FutureTimestamp(future),
            ]
        );
    }
}
