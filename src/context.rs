//! What a handler can learn about a message that came over Redis.

use std::sync::Arc;

/// Describes a message received over Redis (`RedisContext`). A handler reads it with `#[ctx]`, or with
/// `rpc_context::<RedisContext>()`.
#[derive(Debug, Clone)]
pub struct RedisContext {
    channel: Arc<str>,
}

impl RedisContext {
    /// Creates the context of a message published on `channel`.
    pub(crate) fn new(channel: &[u8]) -> Self {
        Self {
            channel: String::from_utf8_lossy(channel).into(),
        }
    }

    /// Returns the channel the message was published on (`getChannel`). With `wildcards` this is the channel itself,
    /// not the glob that matched it.
    pub fn get_channel(&self) -> &str {
        &self.channel
    }
}
