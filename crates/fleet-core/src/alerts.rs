//! Alert wire types, published to `alerts/{vehicle_id}` and stored in the
//! `alerts` table.

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};

use crate::EpochMillis;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertKind {
    LowBattery,
    HighTemp,
    Offline,
}

impl AlertKind {
    pub const ALL: [AlertKind; 3] = [Self::LowBattery, Self::HighTemp, Self::Offline];

    /// Same spelling as the JSON form, used in the database.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::LowBattery => "low_battery",
            Self::HighTemp => "high_temp",
            Self::Offline => "offline",
        }
    }
}

impl fmt::Display for AlertKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

/// Implementing `FromStr` enables `"offline".parse::<AlertKind>()`.
impl FromStr for AlertKind {
    type Err = String;

    fn from_str(s: &str) -> Result<Self, Self::Err> {
        Self::ALL
            .into_iter()
            .find(|k| k.as_str() == s)
            .ok_or_else(|| format!("unknown alert kind `{s}`"))
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlertState {
    Raised,
    Cleared,
}

/// One alert transition: a condition started or stopped.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct Alert {
    pub vehicle_id: String,
    pub kind: AlertKind,
    pub state: AlertState,
    /// When the transition happened (epoch ms).
    pub at: EpochMillis,
    /// The reading that triggered it, if any (battery %, temperature).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub value: Option<f64>,
    pub message: String,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kind_round_trips_through_str_and_json() {
        for kind in AlertKind::ALL {
            assert_eq!(kind.as_str().parse::<AlertKind>(), Ok(kind));
            let json = serde_json::to_string(&kind).unwrap();
            assert_eq!(json, format!("\"{}\"", kind.as_str()));
        }
        assert!("bogus".parse::<AlertKind>().is_err());
    }
}
