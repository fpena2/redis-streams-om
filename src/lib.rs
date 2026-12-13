//! Lightweight Redis Streams micro-ORM with consumer groups, retries and a
//! dead-letter queue.
//!
//! # Getting started
//!
//! Derive [`StreamModel`] on your event struct to generate a `{TypeName}Manager`:
//!
//! ```edition2024
//! use redis_streams_om::*;
//! use serde::{Serialize, Deserialize};
//!
//! #[derive(Serialize, Deserialize, StreamModel)]
//! #[redis(key = "test-events", dlq_key = "dlq-test-dead", max_retries = 3)]
//! pub struct RoomServiceEvent {
//!     pub status: String,
//!     pub room: usize,
//! }
//! ```
//!
//! The generated manager exposes publishing and consuming for that model:
//!
//! ```edition2024,no_run
//! use redis_streams_om::*;
//! use serde::{Serialize, Deserialize};
//!
//! #[derive(Serialize, Deserialize, StreamModel)]
//! #[redis(key = "test-events", dlq_key = "dlq-test-dead", max_retries = 3)]
//! pub struct RoomServiceEvent {
//!     pub status: String,
//!     pub room: usize,
//! }
//!
//! #[tokio::main]
//! async fn main() -> redis::RedisResult<()> {
//!     let mut conn = redis::Client::open("redis://127.0.0.1:6379")?
//!         .get_multiplexed_async_connection()
//!         .await?;
//!
//!     // One-time setup (idempotent, tolerates an existing group).
//!     RoomServiceEventManager::new("Staff").ensure_group_stream(&mut conn).await?;
//!
//!     // Publish.
//!     let event = RoomServiceEvent { status: "clean".into(), room: 1 };
//!     match RoomServiceEventManager::publish(&event, &mut conn).await? {
//!         PublishOutcome::Success => {}
//!         PublishOutcome::Retried(n) => eprintln!("published after {n} retries"),
//!         PublishOutcome::DeadLettered { error } => eprintln!("unserializable: {error}"),
//!     }
//!
//!     // Consume.
//!     let manager = RoomServiceEventManager::new("Staff");
//!     let records = manager.read(None, None, &mut conn).await?;
//!     for record in &records {
//!         let data: RoomServiceEvent = record.data().expect("payload is valid JSON");
//!         manager.ack(record, &mut conn).await?;
//!     }
//!     Ok(())
//! }
//! ```
//!
//! # On-wire layout
//!
//! | Key | Purpose |
//! | --- | --- |
//! | `{key}` | the stream itself; entries carry one `payload` field holding JSON |
//! | `{key}-dead` (or `dlq_key`) | dead-letter stream: `payload`, plus `reason`, `error`, `dlq_at` fields |
//! | `{key}:attempts` | side hash mapping entry id -> delivery failure count (`HINCRBY 1`) |

#![warn(missing_docs, missing_debug_implementations)]

pub use redis_streams_macros::StreamModel;

mod consume;
mod dead_letter;
mod publish;
mod record;
mod route;

pub use consume::{
    FailOutcome, ack_message, autoclaim, fail_message, read_group, read_records, trim_stream,
};
pub use dead_letter::{DLQ_ERROR_FIELD, DLQ_PAYLOAD_FIELD, DLQ_REASON_FIELD, DLQ_TIMESTAMP_FIELD};
pub use publish::{PublishOutcome, ensure_group, publish_event};
pub use record::StreamRecord;
pub use redis::streams::StreamMaxlen;
pub use route::StreamRoute;

/// Field name used to store the JSON payload inside every stream entry.
pub const PAYLOAD_FIELD: &str = "payload";
