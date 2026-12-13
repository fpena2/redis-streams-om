//! ensure_group_stream is idempotent: calling it twice must not error
//! (BUSYGROUP from the second call is tolerated).

use redis_streams_om::StreamModel;
use serde::{Deserialize, Serialize};
use testcontainers_modules::{
    redis::{REDIS_PORT, Redis},
    testcontainers::runners::AsyncRunner,
};

#[derive(Serialize, Deserialize, StreamModel)]
#[redis(key = "idem-events")]
struct IdemEvent {
    n: u32,
}

#[tokio::test]
async fn ensure_group_stream_is_idempotent() {
    let container = Redis::default().start().await.unwrap();
    let host_ip = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(REDIS_PORT).await.unwrap();
    let client = redis::Client::open(format!("redis://{host_ip}:{port}")).unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();

    // First call creates the group (and the stream via MKSTREAM).
    IdemEventManager::new("workers")
        .ensure_group_stream(&mut conn)
        .await
        .unwrap();
    // Second call finds an existing group and must still succeed.
    IdemEventManager::new("workers")
        .ensure_group_stream(&mut conn)
        .await
        .unwrap();

    let event = IdemEvent { n: 7 };
    IdemEventManager::publish(&event, &mut conn).await.unwrap();

    let records = IdemEventManager::new("workers")
        .read(None, None, &mut conn)
        .await
        .unwrap();
    assert_eq!(records.len(), 1);
}
