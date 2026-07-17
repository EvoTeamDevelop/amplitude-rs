use serde_json::{Map, Value};

/// The user to evaluate flags for. At least one of `user_id` / `device_id`
/// is required; `user_properties` participate in targeting rules.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ExperimentUser {
    pub user_id: Option<String>,
    pub device_id: Option<String>,
    pub user_properties: Map<String, Value>,
}

impl ExperimentUser {
    pub fn with_user_id(user_id: impl Into<String>) -> Self {
        Self {
            user_id: Some(user_id.into()),
            ..Self::default()
        }
    }

    pub fn with_device_id(device_id: impl Into<String>) -> Self {
        Self {
            device_id: Some(device_id.into()),
            ..Self::default()
        }
    }

    pub fn user_id(mut self, user_id: impl Into<String>) -> Self {
        self.user_id = Some(user_id.into());
        self
    }

    pub fn device_id(mut self, device_id: impl Into<String>) -> Self {
        self.device_id = Some(device_id.into());
        self
    }

    pub fn user_property(mut self, key: impl Into<String>, value: impl Into<Value>) -> Self {
        self.user_properties.insert(key.into(), value.into());
        self
    }

    /// Cache key identifying this user (+ properties, which affect targeting).
    pub(crate) fn cache_key(&self) -> String {
        format!(
            "{}\n{}\n{}",
            self.user_id.as_deref().unwrap_or(""),
            self.device_id.as_deref().unwrap_or(""),
            Value::Object(self.user_properties.clone())
        )
    }
}
