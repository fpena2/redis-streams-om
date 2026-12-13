# redis-streams-om

Write one struct with a derive, and this library handles `publish`, `read`, `ack`, retries, dead-letter, and crash recovery on Redis Streams.

## Install

```toml
[dependencies]
redis-streams-om = "0.1"
serde = { version = "1", features = ["derive"] }
redis = { version = "1", features = ["tokio-comp"] }
tokio = { version = "1", features = ["macros", "rt-multi-thread", "time"] }
```

## Example

The `tests/` directory has runnable examples for each behavior.

```rust,no_run
#[derive(Serialize, Deserialize, StreamModel)]
#[redis(key = "room-events", dlq_key = "room-events-dead", max_retries = 3)]
struct RoomEvent { status: String, room: usize }

let manager = RoomEventManager::new("staff");
manager.ensure_group_stream(&mut conn).await?;

// optionally, keep the 10 000 newest events
RoomEventManager::trim(10_000, &mut conn).await?;

// publish
let event = RoomEvent { status: "clean".into(), room: 1 };
match RoomEventManager::publish(&event, &mut conn).await? {
    PublishOutcome::Success => println!("published"),
    PublishOutcome::Retried(n) => println!("published after {n} retries"),
    PublishOutcome::DeadLettered { error } => println!("not saved: {error}"),
}

// consume
for record in &manager.read(None, None, &mut conn).await? {
    let data: RoomEvent = record.data()?;
    println!("room {} is {}", data.room, data.status);

    // acknowledge ...
    manager.ack(record, &mut conn).await?;

    // ... or mark a failure and retry later (moves to the DLQ after max_retries)
    // manager.fail(&record, &mut conn).await?;
}

// reclaim work from consumers that stopped before acking
for record in &manager.autoclaim(30_000, None, &mut conn).await? {
    manager.ack(record, &mut conn).await?;
}

// read the dead-letter queue (events that failed too many times)
for letter in &manager.read_dead_letters(None, &mut conn).await? {
    let data: RoomEvent = letter.data()?;
}

```
