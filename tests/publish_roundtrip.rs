//! Happy path: publish returns Success and the payload round-trips through a read.

use redis_streams_om::StreamModel;
use serde::{Deserialize, Serialize};
use testcontainers_modules::{
    redis::{REDIS_PORT, Redis},
    testcontainers::runners::AsyncRunner,
};

#[derive(Debug, Serialize, Deserialize, StreamModel)]
#[redis(key = "pub-ok-events", dlq_key = "pub-ok-dead")]
struct PubOkEvent {
    msg: String,
}

#[tokio::test]
async fn publish_succeeds_and_payload_roundtrips() {
    let container = Redis::default().start().await.unwrap();
    let host_ip = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(REDIS_PORT).await.unwrap();
    let client = redis::Client::open(format!("redis://{host_ip}:{port}")).unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();

    // The container stops when it drops at the end of this test, so every
    // run starts from an empty dataset.

    let manager = PubOkEventManager::new("workers");
    manager.ensure_group_stream(&mut conn).await.unwrap();

    let event = PubOkEvent {
        msg: "hello".into(),
    };
    let outcome = PubOkEventManager::publish(&event, &mut conn).await.unwrap();
    assert!(matches!(outcome, redis_streams_om::PublishOutcome::Success));

    let records = manager.read(None, None, &mut conn).await.unwrap();
    assert_eq!(records.len(), 1);

    let decoded: PubOkEvent = records[0].data().unwrap();
    assert_eq!(decoded.msg, "hello");
}
