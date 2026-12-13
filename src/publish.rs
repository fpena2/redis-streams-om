//! Publishing: group setup and the retry-aware XADD path.

use redis::{AsyncCommands, RedisResult, cmd};
use serde::Serialize;

use crate::PAYLOAD_FIELD;
use crate::dead_letter::dead_letter;
use crate::route::StreamRoute;

/// What happened during a single [`publish_event`] call.
#[derive(Debug, Clone)]
pub enum PublishOutcome {
    /// Written on the first try.
    Success,
    /// Succeeded only after `n` retries.
    Retried(usize),
    /// The library never writes the event to the stream. It parks the event
    /// in the dead-letter queue instead.
    DeadLettered {
        /// The serialization or Redis error that prevented delivery.
        error: String,
    },
}

/// Create the consumer group for `stream_key` (tolerating an existing one).
///
/// Issues `XGROUP CREATE <key> <group> $ MKSTREAM`. The library treats a
/// `BUSYGROUP` response from an already-created group as success.
pub async fn ensure_group<C: AsyncCommands>(
    conn: &mut C,
    stream_key: &str,
    group: &str,
) -> RedisResult<()> {
    let result: RedisResult<String> = cmd("XGROUP")
        .arg("CREATE")
        .arg(stream_key)
        .arg(group)
        .arg("$")
        .arg("MKSTREAM")
        .query_async(conn)
        .await;

    match result {
        Ok(_) => Ok(()),
        Err(e) if is_busy_group(&e) => Ok(()),
        Err(e) => Err(e),
    }
}

/// Serialize `event` to JSON and XADD it to the stream. The function retries
/// transient failures. If serialization fails or retries run out, the library
/// parks the event on [`StreamRoute::dlq_key`] and reports
/// [`PublishOutcome::DeadLettered`].
pub async fn publish_event<E: Serialize, C: AsyncCommands>(
    event: &E,
    conn: &mut C,
    route: &StreamRoute<'_>,
) -> RedisResult<PublishOutcome> {
    let payload = match serde_json::to_string(event) {
        Ok(payload) => payload,
        Err(e) => {
            let error = e.to_string();
            dead_letter(
                conn,
                route.dlq_key,
                "<unserializable>",
                "serde error",
                &error,
            )
            .await?;
            return Ok(PublishOutcome::DeadLettered { error });
        }
    };

    let mut retries_used = 0;
    loop {
        let result: RedisResult<Option<String>> = conn
            .xadd(route.key, "*", &[(PAYLOAD_FIELD, payload.clone())])
            .await;

        match result {
            Ok(_) => {
                return if retries_used == 0 {
                    Ok(PublishOutcome::Success)
                } else {
                    Ok(PublishOutcome::Retried(retries_used))
                };
            }
            Err(e) if retries_used >= route.max_retries => {
                let error = e.to_string();
                dead_letter(conn, route.dlq_key, &payload, "publish failed", &error).await?;
                return Ok(PublishOutcome::DeadLettered { error });
            }
            Err(_) => retries_used += 1,
        }
    }
}

/// Redis reports duplicate consumer groups with a message starting `BUSYGROUP`.
/// The `redis` crate has no dedicated error kind for this, so match the text.
fn is_busy_group(err: &redis::RedisError) -> bool {
    err.to_string().contains("BUSYGROUP")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn busy_group_detection() {
        let e = redis::RedisError::from((
            redis::ErrorKind::Extension,
            "BUSYGROUP Consumer Group name already exists",
        ));
        assert!(is_busy_group(&e));

        let other = redis::RedisError::from((redis::ErrorKind::Extension, "WRONGTYPE"));
        assert!(!is_busy_group(&other));
    }
}
