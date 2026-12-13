//! XAUTOCLAIM recovery: entries a consumer read but never acked can be claimed
//! by another consumer and processed to completion.

use redis_streams_om::StreamModel;
use serde::{Deserialize, Serialize};
use testcontainers::{
    GenericImage,
    core::{IntoContainerPort, WaitFor},
    runners::AsyncRunner,
};

#[derive(Debug, Serialize, Deserialize, StreamModel)]
#[redis(key = "reclaim-events", dlq_key = "reclaim-dead")]
struct ReclaimEvent {
    n: u32,
}

#[tokio::test]
async fn stalled_entries_can_be_claimed_by_another_consumer() {
    // `testcontainers_modules` pins plain Redis to 5.0; XAUTOCLAIM requires >= 6.
    let container = GenericImage::new("redis", "7.2.4")
        .with_exposed_port(6379.tcp())
        .with_wait_for(WaitFor::message_on_stdout("Ready to accept connections"))
        .start()
        .await
        .unwrap();
    let host_ip = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(6379u16).await.unwrap();
    let client = redis::Client::open(format!("redis://{host_ip}:{port}")).unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();

    let manager = ReclaimEventManager::new("workers");
    manager.ensure_group_stream(&mut conn).await.unwrap();

    ReclaimEventManager::publish(&ReclaimEvent { n: 42 }, &mut conn)
        .await
        .unwrap();

    // A worker reads the entry and then "crashes" — no ack, no fail.
    let first = manager.read(None, None, &mut conn).await.unwrap();
    assert_eq!(first.len(), 1);

    // Another consumer in the same group claims the abandoned pending entry.
    let reaper = ReclaimEventManager::new("workers");
    let claimed = reaper.autoclaim(0, None, &mut conn).await.unwrap();
    assert_eq!(claimed.len(), 1);
    let data: ReclaimEvent = claimed[0].data().unwrap();
    assert_eq!(data.n, 42);

    // Acking it drains the pending list for good.
    reaper.ack(&claimed[0], &mut conn).await.unwrap();
    let again = reaper.autoclaim(0, None, &mut conn).await.unwrap();
    assert!(again.is_empty());
}
