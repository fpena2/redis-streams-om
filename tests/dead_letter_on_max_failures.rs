//! Reaching max_retries via fail() parks the entry in the DLQ, removes it from
//! the stream and attaches failure metadata.

use redis_streams_om::StreamModel;
use serde::{Deserialize, Serialize};
use testcontainers_modules::{
    redis::{REDIS_PORT, Redis},
    testcontainers::runners::AsyncRunner,
};

#[derive(Debug, Serialize, Deserialize, StreamModel)]
#[redis(key = "dlq-me-events", dlq_key = "dlq-me-dead", max_retries = 3)]
struct DlqMeEvent {
    n: u32,
}

#[tokio::test]
async fn third_failure_dead_letters_the_entry() {
    let container = Redis::default().start().await.unwrap();
    let host_ip = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(REDIS_PORT).await.unwrap();
    let client = redis::Client::open(format!("redis://{host_ip}:{port}")).unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();

    let manager = DlqMeEventManager::new("workers");
    manager.ensure_group_stream(&mut conn).await.unwrap();

    DlqMeEventManager::publish(&DlqMeEvent { n: 99 }, &mut conn)
        .await
        .unwrap();
    let records = manager.read(None, None, &mut conn).await.unwrap();
    assert_eq!(records.len(), 1);

    // Fail until the retry budget is exhausted.
    for i in 0..2 {
        let outcome = manager.fail(&records[0], &mut conn).await.unwrap();
        assert!(matches!(outcome, redis_streams_om::FailOutcome::Retried(n) if n == i + 1));
    }
    let outcome = manager.fail(&records[0], &mut conn).await.unwrap();
    assert!(matches!(
        outcome,
        redis_streams_om::FailOutcome::DeadLettered
    ));

    // The stream is now empty.
    let xlen: i32 = redis::cmd("XLEN")
        .arg(DlqMeEventManager::KEY)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(xlen, 0);

    // The DLQ carries the original payload.
    let dlq = manager.read_dead_letters(None, &mut conn).await.unwrap();
    assert_eq!(dlq.len(), 1);
    let payload: DlqMeEvent = dlq[0].data().unwrap();
    assert_eq!(payload.n, 99);
}
