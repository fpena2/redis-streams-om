//! Failures below the retry limit keep the entry on the stream and record a
//! delivery count in the attempts hash.

use redis::AsyncCommands;
use redis_streams_om::StreamModel;
use serde::{Deserialize, Serialize};
use testcontainers_modules::{
    redis::{REDIS_PORT, Redis},
    testcontainers::runners::AsyncRunner,
};

#[derive(Serialize, Deserialize, StreamModel)]
#[redis(
    key = "fail-under-events",
    dlq_key = "fail-under-dead",
    max_retries = 3
)]
struct FailUnderEvent {
    n: u32,
}

#[tokio::test]
async fn failing_under_the_limit_is_not_dead_lettered() {
    let container = Redis::default().start().await.unwrap();
    let host_ip = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(REDIS_PORT).await.unwrap();
    let client = redis::Client::open(format!("redis://{host_ip}:{port}")).unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();

    let manager = FailUnderEventManager::new("workers");
    manager.ensure_group_stream(&mut conn).await.unwrap();

    FailUnderEventManager::publish(&FailUnderEvent { n: 1 }, &mut conn)
        .await
        .unwrap();
    let records = manager.read(None, None, &mut conn).await.unwrap();
    assert_eq!(records.len(), 1);

    // First failure under the limit.
    let outcome = manager.fail(&records[0], &mut conn).await.unwrap();
    assert!(matches!(outcome, redis_streams_om::FailOutcome::Retried(1)));

    // The entry stays on the stream...
    let xlen: i32 = redis::cmd("XLEN")
        .arg(FailUnderEventManager::KEY)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(xlen, 1);

    // ...and its attempt counter is tracked in the side hash.
    let attempts: Option<i32> = conn
        .hget(
            format!("{}:attempts", FailUnderEventManager::KEY),
            records[0].item_id(),
        )
        .await
        .unwrap();
    assert_eq!(attempts, Some(1));

    // Nothing has been parked in the DLQ yet.
    let dlq = manager.read_dead_letters(None, &mut conn).await.unwrap();
    assert!(dlq.is_empty());
}
