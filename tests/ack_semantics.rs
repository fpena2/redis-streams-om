//! Acking a record hides it from the group: further reads return nothing new.

use redis_streams_om::StreamModel;
use serde::{Deserialize, Serialize};
use testcontainers_modules::{
    redis::{REDIS_PORT, Redis},
    testcontainers::runners::AsyncRunner,
};

#[derive(Serialize, Deserialize, StreamModel)]
#[redis(key = "ack-events", dlq_key = "ack-dead")]
struct AckEvent {
    n: u32,
}

#[tokio::test]
async fn acked_entries_are_not_redelivered() {
    let container = Redis::default().start().await.unwrap();
    let host_ip = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(REDIS_PORT).await.unwrap();
    let client = redis::Client::open(format!("redis://{host_ip}:{port}")).unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();

    let manager = AckEventManager::new("workers");
    manager.ensure_group_stream(&mut conn).await.unwrap();

    AckEventManager::publish(&AckEvent { n: 5 }, &mut conn)
        .await
        .unwrap();

    let records = manager.read(None, None, &mut conn).await.unwrap();
    assert_eq!(records.len(), 1);

    manager.ack(&records[0], &mut conn).await.unwrap();

    // The entry was consumed and acknowledged; nothing else is pending.
    let again = manager.read(None, None, &mut conn).await.unwrap();
    assert!(again.is_empty());
}
