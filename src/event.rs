use std::collections::HashSet;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// Reserved event type for user-property operations built via [`Identify`].
pub const IDENTIFY_EVENT: &str = "$identify";
/// Reserved event type for revenue events built via [`Revenue`].
pub const REVENUE_EVENT: &str = "revenue_amount";

/// A single analytics event, serialized 1:1 to the Amplitude HTTP V2 payload.
///
/// Amplitude requires `event_type` plus at least one of `user_id` / `device_id`
/// (see [`BaseEvent::is_valid`]).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct BaseEvent {
    pub event_type: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_id: Option<String>,
    /// Event timestamp in milliseconds since epoch. Stamped by the client when unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub time: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_properties: Option<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub user_properties: Option<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub groups: Option<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group_properties: Option<Map<String, Value>>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub app_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub platform: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub os_name: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub os_version: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_brand: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_manufacturer: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub device_model: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub carrier: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub country: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub region: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub city: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub dma: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub language: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quantity: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub revenue: Option<f64>,
    #[serde(rename = "productId", skip_serializing_if = "Option::is_none")]
    pub product_id: Option<String>,
    #[serde(rename = "revenueType", skip_serializing_if = "Option::is_none")]
    pub revenue_type: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub location_lat: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub location_lng: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ip: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idfa: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub idfv: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub adid: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub android_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub event_id: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<i64>,
    /// Deduplication id; Amplitude drops repeats within 7 days. Stamped by the client when unset.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub insert_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub library: Option<String>,
}

impl BaseEvent {
    pub fn new(event_type: impl Into<String>) -> Self {
        Self {
            event_type: event_type.into(),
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

    /// Timestamp in milliseconds since epoch.
    pub fn time(mut self, time_ms: i64) -> Self {
        self.time = Some(time_ms);
        self
    }

    pub fn session_id(mut self, session_id: i64) -> Self {
        self.session_id = Some(session_id);
        self
    }

    pub fn insert_id(mut self, insert_id: impl Into<String>) -> Self {
        self.insert_id = Some(insert_id.into());
        self
    }

    /// Sets `event_properties` from a JSON object; non-object values are ignored.
    pub fn event_properties(mut self, properties: Value) -> Self {
        match properties {
            Value::Object(map) => self.event_properties = Some(map),
            other => {
                tracing::warn!("event_properties must be a JSON object, got: {other}");
            }
        }
        self
    }

    pub fn user_properties(mut self, properties: Map<String, Value>) -> Self {
        self.user_properties = Some(properties);
        self
    }

    /// True when the event can be accepted by the HTTP V2 API:
    /// a non-empty `event_type` and at least one of `user_id` / `device_id`.
    pub fn is_valid(&self) -> bool {
        !self.event_type.is_empty() && (self.user_id.is_some() || self.device_id.is_some())
    }
}

/// Builder for user-property operations, sent as a [`IDENTIFY_EVENT`] event.
///
/// Each property may participate in only one operation per identify call;
/// conflicting calls are skipped with a warning. `clear_all` cannot be
/// combined with any other operation.
#[derive(Clone, Debug, Default)]
pub struct Identify {
    operations: Map<String, Value>,
    seen_properties: HashSet<String>,
}

const OP_SET: &str = "$set";
const OP_SET_ONCE: &str = "$setOnce";
const OP_ADD: &str = "$add";
const OP_APPEND: &str = "$append";
const OP_PREPEND: &str = "$prepend";
const OP_PRE_INSERT: &str = "$preInsert";
const OP_POST_INSERT: &str = "$postInsert";
const OP_REMOVE: &str = "$remove";
const OP_UNSET: &str = "$unset";
const OP_CLEAR_ALL: &str = "$clearAll";

impl Identify {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn set(self, property: impl Into<String>, value: impl Into<Value>) -> Self {
        self.operation(OP_SET, property, value)
    }

    /// Sets the property only if it has no value yet.
    pub fn set_once(self, property: impl Into<String>, value: impl Into<Value>) -> Self {
        self.operation(OP_SET_ONCE, property, value)
    }

    /// Increments a numeric property.
    pub fn add(self, property: impl Into<String>, amount: impl Into<Value>) -> Self {
        self.operation(OP_ADD, property, amount)
    }

    pub fn append(self, property: impl Into<String>, value: impl Into<Value>) -> Self {
        self.operation(OP_APPEND, property, value)
    }

    pub fn prepend(self, property: impl Into<String>, value: impl Into<Value>) -> Self {
        self.operation(OP_PREPEND, property, value)
    }

    /// Prepends only if the value is not already in the list.
    pub fn pre_insert(self, property: impl Into<String>, value: impl Into<Value>) -> Self {
        self.operation(OP_PRE_INSERT, property, value)
    }

    /// Appends only if the value is not already in the list.
    pub fn post_insert(self, property: impl Into<String>, value: impl Into<Value>) -> Self {
        self.operation(OP_POST_INSERT, property, value)
    }

    /// Removes a value from a list property.
    pub fn remove(self, property: impl Into<String>, value: impl Into<Value>) -> Self {
        self.operation(OP_REMOVE, property, value)
    }

    /// Removes the property entirely.
    pub fn unset(self, property: impl Into<String>) -> Self {
        self.operation(OP_UNSET, property, "-")
    }

    /// Removes all user properties. Ignored if any other operation is present,
    /// and blocks any operation added after it.
    pub fn clear_all(mut self) -> Self {
        if self.operations.is_empty() {
            self.operations
                .insert(OP_CLEAR_ALL.to_string(), Value::from("-"));
        } else {
            tracing::warn!("$clearAll cannot be combined with other identify operations, skipping");
        }
        self
    }

    pub fn is_empty(&self) -> bool {
        self.operations.is_empty()
    }

    /// Consumes the builder into the `user_properties` payload of an identify event.
    pub fn into_user_properties(self) -> Map<String, Value> {
        self.operations
    }

    /// Consumes the builder into a ready-to-track [`IDENTIFY_EVENT`] event.
    pub fn into_event(self) -> BaseEvent {
        BaseEvent::new(IDENTIFY_EVENT).user_properties(self.into_user_properties())
    }

    fn operation(
        mut self,
        operation: &str,
        property: impl Into<String>,
        value: impl Into<Value>,
    ) -> Self {
        if self.operations.contains_key(OP_CLEAR_ALL) {
            tracing::warn!("identify already contains $clearAll, skipping {operation}");
            return self;
        }
        let property = property.into();
        if !self.seen_properties.insert(property.clone()) {
            tracing::warn!(
                "property '{property}' already used in this identify, skipping {operation}"
            );
            return self;
        }
        self.operations
            .entry(operation.to_string())
            .or_insert_with(|| Value::Object(Map::new()))
            .as_object_mut()
            .expect("identify operations are always objects")
            .insert(property, value.into());
        self
    }
}

/// Builder for revenue events, sent as a [`REVENUE_EVENT`] event.
#[derive(Clone, Debug)]
pub struct Revenue {
    pub price: f64,
    pub quantity: i64,
    /// Total revenue; when unset Amplitude computes `price * quantity`.
    pub revenue: Option<f64>,
    pub product_id: Option<String>,
    pub revenue_type: Option<String>,
    pub receipt: Option<String>,
    pub receipt_sig: Option<String>,
}

impl Revenue {
    pub fn new(price: f64) -> Self {
        Self {
            price,
            quantity: 1,
            revenue: None,
            product_id: None,
            revenue_type: None,
            receipt: None,
            receipt_sig: None,
        }
    }

    pub fn quantity(mut self, quantity: i64) -> Self {
        self.quantity = quantity;
        self
    }

    pub fn revenue(mut self, revenue: f64) -> Self {
        self.revenue = Some(revenue);
        self
    }

    pub fn product_id(mut self, product_id: impl Into<String>) -> Self {
        self.product_id = Some(product_id.into());
        self
    }

    pub fn revenue_type(mut self, revenue_type: impl Into<String>) -> Self {
        self.revenue_type = Some(revenue_type.into());
        self
    }

    /// Receipt and signature for revenue verification.
    pub fn receipt(mut self, receipt: impl Into<String>, signature: impl Into<String>) -> Self {
        self.receipt = Some(receipt.into());
        self.receipt_sig = Some(signature.into());
        self
    }

    /// A revenue event must carry a non-zero price or an explicit revenue amount.
    pub fn is_valid(&self) -> bool {
        self.price != 0.0 || self.revenue.is_some()
    }

    /// Consumes the builder into a ready-to-track [`REVENUE_EVENT`] event.
    pub fn into_event(self) -> BaseEvent {
        let mut properties = Map::new();
        properties.insert("$price".to_string(), Value::from(self.price));
        properties.insert("$quantity".to_string(), Value::from(self.quantity));
        if let Some(revenue) = self.revenue {
            properties.insert("$revenue".to_string(), Value::from(revenue));
        }
        if let Some(product_id) = self.product_id {
            properties.insert("$productId".to_string(), Value::from(product_id));
        }
        if let Some(revenue_type) = self.revenue_type {
            properties.insert("$revenueType".to_string(), Value::from(revenue_type));
        }
        if let Some(receipt) = self.receipt {
            properties.insert("$receipt".to_string(), Value::from(receipt));
        }
        if let Some(receipt_sig) = self.receipt_sig {
            properties.insert("$receiptSig".to_string(), Value::from(receipt_sig));
        }
        let mut event = BaseEvent::new(REVENUE_EVENT);
        event.event_properties = Some(properties);
        event
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn base_event_serializes_only_set_fields() {
        let event = BaseEvent::new("word_learned")
            .user_id("user-123")
            .time(1_720_000_000_000)
            .session_id(1_720_000_000_000)
            .insert_id("abc-def")
            .event_properties(json!({ "category": "animals", "attempts": 2 }));

        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(
            value,
            json!({
                "event_type": "word_learned",
                "user_id": "user-123",
                "time": 1_720_000_000_000_i64,
                "session_id": 1_720_000_000_000_i64,
                "insert_id": "abc-def",
                "event_properties": { "category": "animals", "attempts": 2 }
            })
        );
    }

    #[test]
    fn base_event_renames_revenue_fields() {
        let mut event = BaseEvent::new("purchase").device_id("device-1");
        event.product_id = Some("premium_monthly".to_string());
        event.revenue_type = Some("purchase".to_string());

        let value = serde_json::to_value(&event).unwrap();
        assert_eq!(value["productId"], "premium_monthly");
        assert_eq!(value["revenueType"], "purchase");
        assert!(value.get("product_id").is_none());
    }

    #[test]
    fn base_event_round_trips_through_json() {
        let event = BaseEvent::new("round_trip")
            .device_id("device-9")
            .time(42)
            .event_properties(json!({ "k": "v" }));
        let json_text = serde_json::to_string(&event).unwrap();
        let restored: BaseEvent = serde_json::from_str(&json_text).unwrap();
        assert_eq!(restored, event);
    }

    #[test]
    fn event_validity_requires_type_and_identity() {
        assert!(!BaseEvent::new("no_identity").is_valid());
        assert!(!BaseEvent::new("").user_id("user-123").is_valid());
        assert!(BaseEvent::new("ok").user_id("user-123").is_valid());
        assert!(BaseEvent::new("ok").device_id("device-1").is_valid());
    }

    #[test]
    fn identify_groups_operations() {
        let properties = Identify::new()
            .set("plan", "premium")
            .set("language", "es")
            .add("games_played", 1)
            .unset("trial_ends_at")
            .into_user_properties();

        assert_eq!(
            serde_json::to_value(&properties).unwrap(),
            json!({
                "$set": { "plan": "premium", "language": "es" },
                "$add": { "games_played": 1 },
                "$unset": { "trial_ends_at": "-" }
            })
        );
    }

    #[test]
    fn identify_skips_duplicate_property() {
        let properties = Identify::new()
            .set("plan", "premium")
            .add("plan", 1)
            .into_user_properties();

        assert_eq!(
            serde_json::to_value(&properties).unwrap(),
            json!({ "$set": { "plan": "premium" } })
        );
    }

    #[test]
    fn clear_all_is_exclusive() {
        let cleared = Identify::new().clear_all().set("plan", "premium");
        assert_eq!(
            serde_json::to_value(cleared.into_user_properties()).unwrap(),
            json!({ "$clearAll": "-" })
        );

        let not_cleared = Identify::new().set("plan", "premium").clear_all();
        assert_eq!(
            serde_json::to_value(not_cleared.into_user_properties()).unwrap(),
            json!({ "$set": { "plan": "premium" } })
        );
    }

    #[test]
    fn identify_event_shape() {
        let event = Identify::new().set("plan", "premium").into_event();
        assert_eq!(event.event_type, IDENTIFY_EVENT);
        assert_eq!(
            serde_json::to_value(event.user_properties.unwrap()).unwrap(),
            json!({ "$set": { "plan": "premium" } })
        );
    }

    #[test]
    fn revenue_event_uses_dollar_properties() {
        let event = Revenue::new(4.99)
            .quantity(2)
            .product_id("premium_monthly")
            .revenue_type("purchase")
            .into_event();

        assert_eq!(event.event_type, REVENUE_EVENT);
        assert_eq!(
            serde_json::to_value(event.event_properties.unwrap()).unwrap(),
            json!({
                "$price": 4.99,
                "$quantity": 2,
                "$productId": "premium_monthly",
                "$revenueType": "purchase"
            })
        );
    }

    #[test]
    fn revenue_validity() {
        assert!(Revenue::new(4.99).is_valid());
        assert!(!Revenue::new(0.0).is_valid());
        assert!(Revenue::new(0.0).revenue(9.99).is_valid());
    }
}
