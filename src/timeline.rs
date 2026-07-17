use crate::event::BaseEvent;

/// Where in the pipeline a plugin runs.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum PluginType {
    /// Runs first, before enrichment (e.g. filtering, sampling).
    Before,
    /// Modifies events before upload (e.g. device context).
    Enrichment,
    /// Receives a copy of each finished event to forward elsewhere;
    /// cannot modify or drop it. Amplitude upload itself is built in.
    Destination,
}

/// A pipeline step executed synchronously on the thread calling `track`.
/// Return `None` to drop the event (ignored for `Destination` plugins).
pub trait Plugin: Send + Sync {
    fn plugin_type(&self) -> PluginType {
        PluginType::Enrichment
    }

    fn execute(&self, event: BaseEvent) -> Option<BaseEvent>;
}

#[derive(Default)]
pub(crate) struct Timeline {
    before: Vec<Box<dyn Plugin>>,
    enrichment: Vec<Box<dyn Plugin>>,
    destination: Vec<Box<dyn Plugin>>,
}

impl Timeline {
    pub(crate) fn add(&mut self, plugin: Box<dyn Plugin>) {
        match plugin.plugin_type() {
            PluginType::Before => self.before.push(plugin),
            PluginType::Enrichment => self.enrichment.push(plugin),
            PluginType::Destination => self.destination.push(plugin),
        }
    }

    /// Runs the event through before + enrichment chains, then fans a copy
    /// out to destination plugins. `None` means a plugin dropped the event.
    pub(crate) fn process(&self, event: BaseEvent) -> Option<BaseEvent> {
        let mut event = event;
        for plugin in self.before.iter().chain(&self.enrichment) {
            event = plugin.execute(event)?;
        }
        for plugin in &self.destination {
            plugin.execute(event.clone());
        }
        Some(event)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct AddPrefix;
    impl Plugin for AddPrefix {
        fn execute(&self, mut event: BaseEvent) -> Option<BaseEvent> {
            event.event_type = format!("prefixed_{}", event.event_type);
            Some(event)
        }
    }

    struct DropAll;
    impl Plugin for DropAll {
        fn plugin_type(&self) -> PluginType {
            PluginType::Before
        }
        fn execute(&self, _event: BaseEvent) -> Option<BaseEvent> {
            None
        }
    }

    #[test]
    fn enrichment_plugins_modify_events() {
        let mut timeline = Timeline::default();
        timeline.add(Box::new(AddPrefix));
        let event = timeline.process(BaseEvent::new("signup")).unwrap();
        assert_eq!(event.event_type, "prefixed_signup");
    }

    #[test]
    fn before_plugin_can_drop_events() {
        let mut timeline = Timeline::default();
        timeline.add(Box::new(DropAll));
        timeline.add(Box::new(AddPrefix));
        assert!(timeline.process(BaseEvent::new("signup")).is_none());
    }
}
