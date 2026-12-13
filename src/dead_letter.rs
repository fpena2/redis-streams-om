//! The shared dead-letter writer and the metadata fields it stores alongside
//! each parked payload.

use std::time::{SystemTime, UNIX_EPOCH};

use redis::{AsyncCommands, RedisResult};

// Fields stored in addition to `payload` on every dead-letter entry.

/// The JSON payload field (same name as used on regular entries).
pub const DLQ_PAYLOAD_FIELD: &str = "payload";

/// Why the entry was parked (`publish failed`, `serde error`, `max retries exceeded`).
pub const DLQ_REASON_FIELD: &str = "reason";

/// The underlying Redis/serialization error message.
pub const DLQ_ERROR_FIELD: &str = "error";

/// Unix time (ms) at the moment the entry was dead-lettered.
pub const DLQ_TIMESTAMP_FIELD: &str = "dlq_at";

/// Park an entry on the dead-letter stream with a reason and error description.
pub(crate) async fn dead_letter<C: AsyncCommands>(
    conn: &mut C,
    dlq_key: &str,
    payload: &str,
    reason: &str,
    error: &str,
) -> RedisResult<()> {
    let _: RedisResult<Option<String>> = conn
        .xadd(
            dlq_key,
            "*",
            &[
                (DLQ_PAYLOAD_FIELD, payload.to_string()),
                (DLQ_REASON_FIELD, reason.to_string()),
                (DLQ_ERROR_FIELD, error.to_string()),
                (DLQ_TIMESTAMP_FIELD, now_millis().to_string()),
            ],
        )
        .await?;
    Ok(())
}

fn now_millis() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or(0)
}
