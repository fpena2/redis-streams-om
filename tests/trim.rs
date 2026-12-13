//! Trim caps stream growth: after trimming, the stream holds at most the given
//! count and the oldest entries are gone.

use redis_streams_om::StreamModel;
use serde::{Deserialize, Serialize};
use testcontainers_modules::{
    redis::{REDIS_PORT, Redis},
    testcontainers::runners::AsyncRunner,
};

#[derive(Debug, Serialize, Deserialize, StreamModel)]
#[redis(key = "trim-events", dlq_key = "trim-dead")]
struct TrimEvent {
    n: u32,
}

#[tokio::test]
async fn trimming_caps_the_stream() {
    let container = Redis::default().start().await.unwrap();
    let host_ip = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(REDIS_PORT).await.unwrap();
    let client = redis::Client::open(format!("redis://{host_ip}:{port}")).unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();

    for n in 0..10 {
        TrimEventManager::publish(&TrimEvent { n }, &mut conn)
            .await
            .unwrap();
    }

    let deleted = TrimEventManager::trim(5, &mut conn).await.unwrap();
    assert_eq!(deleted, 5);

    let xlen: i32 = redis::cmd("XLEN")
        .arg(TrimEventManager::KEY)
        .query_async(&mut conn)
        .await
        .unwrap();
    assert_eq!(xlen, 5);

    // The surviving entries are the newest ones.
    let remaining = redis_streams_om::read_records(&mut conn, TrimEventManager::KEY, None)
        .await
        .unwrap();
    assert_eq!(remaining.len(), 5);
    for record in &remaining {
        let data: TrimEvent = record.data().unwrap();
        assert!(data.n >= 5);
    }
}
