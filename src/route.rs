//! [`StreamRoute`]: where an event lives and where it goes when it can't be delivered.

/// Where a model's events are published to and how they fail over: the stream
/// key, its dead-letter counterpart, and how many retries each entry gets.
#[derive(Debug, Clone)]
pub struct StreamRoute<'a> {
    /// The primary stream key.
    pub key: &'a str,
    /// The dead-letter stream key.
    pub dlq_key: &'a str,
    /// Delivery failures tolerated before an entry is dead-lettered.
    pub max_retries: usize,
}
