use crate::event::BaseEvent;
use crate::timeline::Plugin;

/// Device/app values stamped onto every event that doesn't set them itself.
/// The host app fills this from its platform APIs — the SDK stays
/// platform-agnostic.
#[derive(Clone, Debug, Default)]
pub struct DeviceContext {
    pub platform: Option<String>,
    pub os_name: Option<String>,
    pub os_version: Option<String>,
    pub device_manufacturer: Option<String>,
    pub device_model: Option<String>,
    pub app_version: Option<String>,
    pub language: Option<String>,
    /// Stable per-install id (e.g. persisted in the keychain).
    pub device_id: Option<String>,
}

/// Enrichment plugin applying a [`DeviceContext`]; event fields win over
/// context fields.
pub struct ContextPlugin {
    context: DeviceContext,
}

impl ContextPlugin {
    pub fn new(context: DeviceContext) -> Self {
        Self { context }
    }
}

impl Plugin for ContextPlugin {
    fn execute(&self, mut event: BaseEvent) -> Option<BaseEvent> {
        let context = &self.context;
        event.platform = event.platform.or_else(|| context.platform.clone());
        event.os_name = event.os_name.or_else(|| context.os_name.clone());
        event.os_version = event.os_version.or_else(|| context.os_version.clone());
        event.device_manufacturer = event
            .device_manufacturer
            .or_else(|| context.device_manufacturer.clone());
        event.device_model = event.device_model.or_else(|| context.device_model.clone());
        event.app_version = event.app_version.or_else(|| context.app_version.clone());
        event.language = event.language.or_else(|| context.language.clone());
        event.device_id = event.device_id.or_else(|| context.device_id.clone());
        Some(event)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fills_missing_fields_and_keeps_explicit_ones() {
        let plugin = ContextPlugin::new(DeviceContext {
            platform: Some("iOS".to_string()),
            os_version: Some("18.5".to_string()),
            device_id: Some("device-12345".to_string()),
            ..DeviceContext::default()
        });

        let mut event = BaseEvent::new("test");
        event.os_version = Some("custom".to_string());
        let event = plugin.execute(event).unwrap();

        assert_eq!(event.platform.as_deref(), Some("iOS"));
        assert_eq!(event.os_version.as_deref(), Some("custom"));
        assert_eq!(event.device_id.as_deref(), Some("device-12345"));
        assert_eq!(event.device_model, None);
    }
}
