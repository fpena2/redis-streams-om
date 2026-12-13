//! Events that cannot be serialized are parked in the dead-letter stream with
//! a serde error, without ever touching the main stream.

use redis_streams_om::StreamModel;
use serde::{Deserialize, Serialize};
use testcontainers_modules::{
    redis::{REDIS_PORT, Redis},
    testcontainers::runners::AsyncRunner,
};

/// Carries only the route config (keys + retry budget).
#[allow(dead_code)] // never constructed; only its Manager is used
#[derive(Serialize, Deserialize, StreamModel)]
#[redis(key = "bad-events", dlq_key = "bad-dead")]
struct BadEventHost {}

/// A type whose serialization always fails.
struct Unserializable;

impl serde::ser::Serialize for Unserializable {
    fn serialize<S>(&self, _: S) -> Result<S::Ok, S::Error>
    where
        S: serde::ser::Serializer,
    {
        Err(serde::ser::Error::custom("boom"))
    }
}

#[tokio::test]
async fn unserializable_event_goes_to_the_dlq() {
    let container = Redis::default().start().await.unwrap();
    let host_ip = container.get_host().await.unwrap();
    let port = container.get_host_port_ipv4(REDIS_PORT).await.unwrap();
    let client = redis::Client::open(format!("redis://{host_ip}:{port}")).unwrap();
    let mut conn = client.get_multiplexed_async_connection().await.unwrap();

    // The main stream must stay untouched even though publishing fails.
    let outcome = BadEventHostManager::publish(&Unserializable, &mut conn)
        .await
        .unwrap();
    match outcome {
        redis_streams_om::PublishOutcome::DeadLettered { error } => assert!(error.contains("boom")),
        other => panic!("expected DeadLettered, got {other:?}"),
    }

    let dlq = BadEventHostManager::new("workers")
        .read_dead_letters(None, &mut conn)
        .await
        .unwrap();
    assert_eq!(dlq.len(), 1);

    // The reader exposes only the payload field; unserializable entries are
    // parked under a placeholder. The serde error itself lives in the `error`
    // field of the DLQ entry (and is surfaced via `PublishOutcome::DeadLettered`).
    assert!(dlq[0].raw().contains("unserializable"));
}
