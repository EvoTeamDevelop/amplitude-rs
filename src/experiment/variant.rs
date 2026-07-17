use serde::{Deserialize, Serialize};

/// A variant assigned to a user for one flag, as returned by the
/// Evaluation API (`/v1/vardata`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Variant {
    /// Variant key, e.g. "on" / "off" / "control" / "treatment".
    #[serde(default)]
    pub key: String,
    /// Optional variant-specific JSON payload configured in Amplitude.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub payload: Option<serde_json::Value>,
    /// Experiment key, present when the flag is an experiment.
    #[serde(rename = "expKey", skip_serializing_if = "Option::is_none")]
    pub exp_key: Option<String>,
}

impl Variant {
    /// True for any assigned variant except the "off" default.
    pub fn is_on(&self) -> bool {
        !self.key.is_empty() && self.key != "off"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_vardata_shape() {
        let variant: Variant = serde_json::from_value(json!({
            "key": "treatment",
            "payload": { "color": "green" },
            "expKey": "exp-1"
        }))
        .unwrap();
        assert_eq!(variant.key, "treatment");
        assert_eq!(variant.payload.unwrap()["color"], "green");
        assert_eq!(variant.exp_key.as_deref(), Some("exp-1"));
    }

    #[test]
    fn is_on_semantics() {
        assert!(
            Variant {
                key: "on".into(),
                ..Default::default()
            }
            .is_on()
        );
        assert!(
            Variant {
                key: "treatment".into(),
                ..Default::default()
            }
            .is_on()
        );
        assert!(
            !Variant {
                key: "off".into(),
                ..Default::default()
            }
            .is_on()
        );
        assert!(!Variant::default().is_on());
    }
}
