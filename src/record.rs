//! Stream records: an entry id paired with its raw JSON payload.

use serde::de::DeserializeOwned;

/// A single stream entry as returned by the reader helpers.
#[derive(Debug, Clone)]
pub struct StreamRecord {
    item_id: String,
    payload: String,
}

impl StreamRecord {
    /// Build a record from a Redis entry id, such as `"1690000000000-0"`, and
    /// its raw JSON payload.
    #[must_use]
    pub fn new(item_id: impl Into<String>, payload: impl Into<String>) -> Self {
        Self {
            item_id: item_id.into(),
            payload: payload.into(),
        }
    }

    /// The Redis stream entry id.
    #[must_use]
    pub fn item_id(&self) -> &str {
        &self.item_id
    }

    /// The raw JSON payload exactly as stored on the stream.
    #[must_use]
    pub fn raw(&self) -> &str {
        &self.payload
    }

    /// Deserialize the payload into `T`.
    pub fn data<T: DeserializeOwned>(&self) -> Result<T, serde_json::Error> {
        serde_json::from_str(&self.payload)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn data_roundtrip() {
        #[derive(Debug, PartialEq, serde::Serialize, serde::Deserialize)]
        struct E {
            room: u8,
        }

        let rec = StreamRecord::new("1-1", r#"{"room":3}"#);
        let e: E = rec.data().unwrap();
        assert_eq!(e, E { room: 3 });
        assert_eq!(rec.item_id(), "1-1");
    }

    #[test]
    fn data_propagates_errors() {
        let rec = StreamRecord::new("1-1", "{not json");
        assert!(rec.data::<String>().is_err());
    }
}
