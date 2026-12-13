//! Consuming: group reads, acknowledgements and failure bookkeeping.

use redis::{AsyncCommands, RedisResult};

use crate::PAYLOAD_FIELD;
use crate::dead_letter::dead_letter;
use crate::record::StreamRecord;
use crate::route::StreamRoute;

/// What happened during a single [`fail_message`] call.
#[derive(Debug, Clone)]
pub enum FailOutcome {
    /// The library records the failure, and the entry stays on the stream
    /// for another delivery.
    Retried(usize),
    /// `max_retries` was reached: the entry was dead-lettered, removed from the
    /// stream and acked (so it leaves the pending entries list).
    DeadLettered,
}

/// Read new entries delivered to `consumer` within `group` (stream id `>`).
pub async fn read_group<C: AsyncCommands>(
    conn: &mut C,
    stream_key: &str,
    group: &str,
    consumer: &str,
    count: usize,
    block_ms: Option<usize>,
) -> RedisResult<Vec<StreamRecord>> {
    let keys = [stream_key.to_string()];
    let ids = [">".to_string()];

    let mut opts = redis::streams::StreamReadOptions::default().group(group, consumer);
    if count > 0 {
        opts = opts.count(count);
    }
    if let Some(ms) = block_ms {
        opts = opts.block(ms);
    }

    let reply: Option<redis::streams::StreamReadReply> =
        conn.xread_options(&keys, &ids, &opts).await?;

    let mut records = Vec::new();
    if let Some(reply) = reply {
        for key in reply.keys {
            for entry in key.ids {
                let payload = entry.get::<String>(PAYLOAD_FIELD).unwrap_or_default();
                records.push(StreamRecord::new(entry.id, payload));
            }
        }
    }

    Ok(records)
}

/// Read the first `count` entries of a plain stream from its head, such as
/// the dead-letter queue.
pub async fn read_records<C: AsyncCommands>(
    conn: &mut C,
    stream_key: &str,
    count: Option<usize>,
) -> RedisResult<Vec<StreamRecord>> {
    let reply: redis::streams::StreamRangeReply = match count {
        Some(n) => conn.xrange_count(stream_key, "-", "+", n).await?,
        None => conn.xrange_all(stream_key).await?,
    };

    let mut records = Vec::new();
    for entry in reply.ids {
        let payload = entry.get::<String>(PAYLOAD_FIELD).unwrap_or_default();
        records.push(StreamRecord::new(entry.id, payload));
    }
    Ok(records)
}

/// Trims a stream so that it holds at most `maxlen` entries (XTRIM), returning
/// the number of entries deleted. Pass [`StreamMaxlen::Approx`] for queue-friendly,
/// macro-node-based trimming. [`StreamMaxlen::Exact`] guarantees exactly
/// `maxlen` entries remain.
pub async fn trim_stream<C: AsyncCommands>(
    conn: &mut C,
    stream_key: &str,
    maxlen: redis::streams::StreamMaxlen,
) -> RedisResult<usize> {
    let deleted: usize = conn.xtrim(stream_key, maxlen).await?;
    Ok(deleted)
}

/// Claim entries from `group`'s pending list that have been idle for at least
/// `min_idle_ms` milliseconds and reassign them to `consumer` (XAUTOCLAIM).
///
/// Use this to recover work left behind by a consumer that crashed without
/// acking. Claimed records stay pending until they are [`ack_message`]ed or
/// [`fail_message`]ed, exactly as with [`read_group`].
pub async fn autoclaim<C: AsyncCommands>(
    conn: &mut C,
    stream_key: &str,
    group: &str,
    consumer: &str,
    min_idle_ms: u64,
    count: Option<usize>,
) -> RedisResult<Vec<StreamRecord>> {
    let mut opts = redis::streams::StreamAutoClaimOptions::default();
    if let Some(n) = count {
        opts = opts.count(n);
    }

    let reply: redis::streams::StreamAutoClaimReply = conn
        .xautoclaim_options(stream_key, group, consumer, min_idle_ms, "0-0", opts)
        .await?;

    let mut records = Vec::new();
    for entry in reply.claimed {
        let payload = entry.get::<String>(PAYLOAD_FIELD).unwrap_or_default();
        records.push(StreamRecord::new(entry.id, payload));
    }
    Ok(records)
}

/// Acknowledge `record` within `group` and drop any attempts bookkeeping for it.
pub async fn ack_message<C: AsyncCommands>(
    conn: &mut C,
    route: &StreamRoute<'_>,
    group: &str,
    record: &StreamRecord,
) -> RedisResult<()> {
    let _: RedisResult<usize> = conn.xack(route.key, group, &[record.item_id()]).await?;
    let attempts_key = format!("{}:attempts", route.key);
    let _: RedisResult<usize> = conn.hdel(&attempts_key, record.item_id()).await;
    Ok(())
}

/// Record a delivery failure for `record`. Increments the per-entry counter in
/// the `{key}:attempts` side hash. Once `route.max_retries` failures have been
/// accumulated the entry is dead-lettered, deleted from the stream and acked.
pub async fn fail_message<C: AsyncCommands>(
    conn: &mut C,
    route: &StreamRoute<'_>,
    group: &str,
    record: &StreamRecord,
) -> RedisResult<FailOutcome> {
    let attempts_key = format!("{}:attempts", route.key);
    let deliveries: i64 = conn.hincr(&attempts_key, record.item_id(), 1).await?;

    if (deliveries as usize) < route.max_retries {
        return Ok(FailOutcome::Retried(deliveries as usize));
    }

    dead_letter(
        conn,
        route.dlq_key,
        record.raw(),
        "max retries exceeded",
        &format!("attempt {deliveries} of {}", route.max_retries),
    )
    .await?;
    let _: RedisResult<usize> = conn.xdel(route.key, &[record.item_id()]).await?;
    // Best-effort cleanup: the attempt counter is no longer meaningful.
    let _: RedisResult<usize> = conn.hdel(&attempts_key, record.item_id()).await;
    // Ack so the entry leaves the pending entries list (XDEL alone does not).
    let _: RedisResult<usize> = conn.xack(route.key, group, &[record.item_id()]).await?;

    Ok(FailOutcome::DeadLettered)
}
