//! The server side of the transport (`ServerRedis`).
//!
//! Two parts run while the server serves. The *keeper* owns the connection: it notices that it is lost, connects
//! again and subscribes again (rules TR-14 and TR-15), and publishes the current connection for the answers. The
//! *dispatcher* takes messages from the queue, which outlives the connections, and starts a task for each.

use std::{collections::HashMap, collections::HashSet, io, sync::Arc, time::Duration};

use pravel::{
    BoxFuture, HandlerKind, MessageRouter, RequestKind, RequestPacket, ResponsePacket,
    RunningServer, Transport, Value,
};
use serde_json::json;
use tokio::{
    sync::{Semaphore, watch},
    task::{JoinError, JoinSet},
    time::sleep,
};

use crate::{
    RedisContext,
    address::{Address, AddressError, SHOWN_LOG_CHARS, shown},
    connection::{
        self, AbortOnDrop, Connection, Delivery, Dialer, Mailbox, QUEUE_BYTES, failure, mailbox,
        report_timer,
    },
};

/// The default limit for the text of one message: 16 MiB.
pub(crate) const DEFAULT_MAX_MESSAGE_SIZE: usize = 16 * 1024 * 1024;

/// How many messages run at a time unless told otherwise.
const DEFAULT_MAX_CONCURRENT_MESSAGES: usize = 1000;

/// The first wait before connecting again (rule TR-14).
const FIRST_RETRY: Duration = Duration::from_millis(100);

/// The longest wait before connecting again (rule TR-14).
const LAST_RETRY: Duration = Duration::from_secs(10);

/// What the caller gets when the answer cannot be sent (rule TR-9, as RX2).
const INTERNAL_ERROR: &str = "Internal server error";

/// Receives messages over Redis Pub/Sub, compatible with NestJS's `Transport.REDIS`. Every instance of a service
/// receives every message: use NATS with a queue group, or `pravel-queue`, to share work.
///
/// Delivery is **at most once**: a message published while nobody is subscribed, or while the server reconnects, is
/// lost. Use `pravel-queue` when it must not be.
pub struct RedisServer {
    address: Result<Address, AddressError>,
    wildcards: bool,
    max_message_size: usize,
    max_concurrent_messages: usize,
    queue_bytes: usize,
    dialer: Option<Dialer>,
}

impl RedisServer {
    /// Uses the Redis at `url`: `redis://user:password@host:6379`, or `rediss://` with the feature `tls`. A URL that
    /// cannot be used makes `listen` fail (`options` of `Transport.REDIS`).
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            address: Address::parse(&url.into()),
            wildcards: false,
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
            max_concurrent_messages: DEFAULT_MAX_CONCURRENT_MESSAGES,
            queue_bytes: QUEUE_BYTES,
            dialer: None,
        }
    }

    /// Treats text patterns as globs, `orders.*` (`wildcards`). Default `false`. A glob that has event handlers only
    /// never answers a request, not even with the error that nothing handles it.
    #[must_use]
    pub fn wildcards(mut self, wildcards: bool) -> Self {
        self.wildcards = wildcards;
        self
    }

    /// Sets the maximum size of a message in bytes, in both directions (`maxBufferSize`). Default 16 MiB.
    #[must_use]
    pub fn max_message_size(mut self, bytes: usize) -> Self {
        self.max_message_size = bytes;
        self
    }

    /// Sets how many messages run at a time (`maxConcurrentMessages`). Default 1000; 0 counts as 1.
    #[must_use]
    pub fn max_concurrent_messages(mut self, count: usize) -> Self {
        self.max_concurrent_messages = count;
        self
    }

    /// Replaces the way a connection is opened.
    #[cfg(test)]
    pub(crate) fn with_dialer(mut self, dialer: Dialer) -> Self {
        self.dialer = Some(dialer);
        self
    }

    /// Shrinks the queue of waiting messages.
    #[cfg(test)]
    pub(crate) fn with_queue_bytes(mut self, bytes: usize) -> Self {
        self.queue_bytes = bytes;
        self
    }
}

impl Transport for RedisServer {
    /// Names the Redis: scheme, host and port only (rules TR-17 and SEC-2).
    fn address(&self) -> Option<String> {
        Some(match &self.address {
            Ok(address) => address.to_string(),
            Err(_) => "Redis".to_owned(),
        })
    }

    /// Connects, subscribes to every pattern, and returns the future that serves once all are confirmed (rule TR-4).
    /// Fails for a URL that cannot be used and when the first connection fails.
    async fn listen(
        self,
        router: MessageRouter,
        shutdown: BoxFuture<'static, ()>,
    ) -> io::Result<RunningServer> {
        let address = self.address.map_err(|_| connection::invalid_url())?;
        let dialer = match self.dialer {
            Some(dialer) => dialer,
            None => connection::dialer(&address)?,
        };
        address.warn_if_plain_password();
        let subscriptions = Arc::new(Subscriptions::of(&router, self.wildcards));
        let (mail, inbox) = mailbox(self.queue_bytes);
        let first = subscriptions
            .connect(&dialer, mail.clone())
            .await
            .map_err(|error| failure(&address, &error))?;
        tracing::info!("microservice listening on {address}");
        let (current, connections) = watch::channel(Some(first.clone()));
        let dispatcher = Dispatcher {
            handling: Arc::new(Handling {
                router,
                subscriptions: Arc::clone(&subscriptions),
                address: address.clone(),
                connections,
                limit: self.max_message_size,
            }),
            slots: Arc::new(Semaphore::new(
                self.max_concurrent_messages
                    .clamp(1, Semaphore::MAX_PERMITS),
            )),
            inbox,
        };
        let keeper = keep(first, dialer, mail, subscriptions, address, current);
        Ok(Box::pin(async move {
            let keeper = AbortOnDrop(tokio::spawn(keeper).abort_handle());
            dispatcher.serve(shutdown, keeper).await;
            Ok(())
        }))
    }
}

/// What the server subscribes to.
struct Subscriptions {
    channels: Vec<String>,
    globs: Vec<String>,
    /// The globs that have a message handler.
    message_globs: HashSet<String>,
}

impl Subscriptions {
    /// Lists every route of the router once, as a channel or, with `wildcards` and a text pattern, as a glob
    /// (rules TR-2, TR-4 and TR-5).
    fn of(router: &MessageRouter, wildcards: bool) -> Self {
        let mut routes: HashMap<&str, (bool, bool)> = HashMap::new();
        for (pattern, kind) in router.patterns() {
            let glob = wildcards && pattern.value().is_string();
            let entry = routes.entry(pattern.route()).or_insert((glob, false));
            entry.1 |= kind == HandlerKind::Message;
        }
        let mut subscriptions = Self {
            channels: Vec::new(),
            globs: Vec::new(),
            message_globs: HashSet::new(),
        };
        for (route, (glob, answers)) in routes {
            if !glob {
                subscriptions.channels.push(route.to_owned());
                continue;
            }
            subscriptions.globs.push(route.to_owned());
            if answers {
                subscriptions.message_globs.insert(route.to_owned());
            }
        }
        subscriptions
    }

    /// Opens a connection and subscribes to everything. Fails when a subscription is not confirmed.
    async fn connect(&self, dialer: &Dialer, mail: Mailbox) -> redis::RedisResult<Connection> {
        let connection = Connection::open(dialer, mail).await?;
        connection.subscribe(&self.channels, false).await?;
        connection.subscribe(&self.globs, true).await?;
        Ok(connection)
    }
}

/// Returns how long to wait before an attempt, between a half and all of `delay` as `random` says.
fn jittered(delay: Duration, random: u64) -> Duration {
    let millis = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
    let half = millis / 2;
    let span = millis.saturating_sub(half).saturating_add(1);
    Duration::from_millis(half.saturating_add(random % span))
}

/// Returns the wait after `delay`: twice as long, 10 seconds at most.
fn doubled(delay: Duration) -> Duration {
    delay.saturating_mul(2).min(LAST_RETRY)
}

/// Watches the connection and, whenever it is lost, connects and subscribes again, for ever (rule TR-14). The
/// current connection is published through `current`; there is none while the server reconnects.
async fn keep(
    mut connection: Connection,
    dialer: Dialer,
    mail: Mailbox,
    subscriptions: Arc<Subscriptions>,
    address: Address,
    current: watch::Sender<Option<Connection>>,
) {
    loop {
        connection.broken().await;
        current.send_replace(None);
        tracing::warn!("the connection to {address} was lost, connecting again");
        let mut delay = FIRST_RETRY;
        connection = loop {
            // Without randomness the wait is only less spread out.
            let random = getrandom::u64().unwrap_or(0);
            sleep(jittered(delay, random)).await;
            match subscriptions.connect(&dialer, mail.clone()).await {
                Ok(fresh) => break fresh,
                Err(error) => {
                    tracing::warn!("cannot connect to {address}: {}", failure(&address, &error))
                }
            }
            delay = doubled(delay);
        };
        current.send_replace(Some(connection.clone()));
        tracing::info!("connected to {address} again");
    }
}

/// Starts a task for every message.
struct Dispatcher {
    handling: Arc<Handling>,
    slots: Arc<Semaphore>,
    inbox: connection::Inbox,
}

impl Dispatcher {
    /// Serves until `shutdown` resolves, then unsubscribes, drops what has not started, and waits for the running
    /// handlers and their answers (rule TR-16).
    async fn serve(mut self, mut shutdown: BoxFuture<'static, ()>, keeper: AbortOnDrop) {
        let mut running: JoinSet<()> = JoinSet::new();
        let mut report = report_timer();
        loop {
            let slots = Arc::clone(&self.slots);
            let inbox = &mut self.inbox;
            // The slot first: without one the message stays in the queue, where its bytes are counted.
            let next = async {
                let slot = slots.acquire_owned().await.ok()?;
                Some((slot, inbox.recv().await?))
            };
            tokio::select! {
                biased;
                () = &mut shutdown => break,
                // Before the messages, so that a flood cannot starve it (rule TR-8).
                _ = report.tick() => self.inbox.report_dropped(),
                Some(ended) = running.join_next(), if !running.is_empty() => log_ended(ended),
                Some((slot, delivery)) = next => {
                    let handling = Arc::clone(&self.handling);
                    running.spawn(async move {
                        // Held until the answer is published.
                        let _slot = slot;
                        handling.handle(delivery).await;
                    });
                }
            }
        }
        // No new connection from here on; the current one stays for the answers.
        drop(keeper);
        let connection = self.handling.connections.borrow().clone();
        if let Some(connection) = connection {
            let subscriptions = &self.handling.subscriptions;
            let channels = connection.unsubscribe(&subscriptions.channels, false).await;
            let globs = connection.unsubscribe(&subscriptions.globs, true).await;
            if let Some(error) = channels.and(globs).err() {
                tracing::warn!(
                    "cannot unsubscribe: {}",
                    failure(&self.handling.address, &error)
                );
            }
        }
        // Dropping the inbox drops what has not started.
        self.inbox.report_dropped();
        drop(self.inbox);
        while let Some(ended) = running.join_next().await {
            log_ended(ended);
        }
    }
}

/// Logs a message task that did not end by itself.
fn log_ended(ended: Result<(), JoinError>) {
    if let Err(error) = ended {
        tracing::error!("a message task failed: {error}");
    }
}

/// What a received message is (rule TR-6).
#[derive(Debug, PartialEq)]
enum Incoming {
    /// A packet with an `id`, to be answered with it.
    Request { id: Value, data: Value },
    /// A message without an answer.
    Event(Value),
    /// The answer of some service, on a channel a glob matched.
    Answer,
    /// An `id` that is neither a number nor a short text.
    InvalidId,
}

/// Tells what the text of a message is. Fails for text that is not JSON.
fn classify(text: &[u8]) -> Result<Incoming, serde_json::Error> {
    let value: Value = serde_json::from_slice(text)?;
    let has = |key: &str| value.get(key).is_some();
    if value.get("id").is_some_and(|id| !id.is_null())
        && (has("response") || has("err") || has("isDisposed"))
    {
        return Ok(Incoming::Answer);
    }
    if !has("pattern") && !has("data") {
        return Ok(Incoming::Event(value));
    }
    let packet: RequestPacket = serde_json::from_value(value)?;
    Ok(match packet.kind() {
        RequestKind::Event => Incoming::Event(packet.data),
        RequestKind::Request => match packet.id {
            Some(id) => Incoming::Request {
                id,
                data: packet.data,
            },
            None => Incoming::InvalidId,
        },
        _ => Incoming::InvalidId,
    })
}

/// What every message task needs.
struct Handling {
    router: MessageRouter,
    subscriptions: Arc<Subscriptions>,
    address: Address,
    connections: watch::Receiver<Option<Connection>>,
    limit: usize,
}

impl Handling {
    /// Runs the handlers of one message and publishes the answer of a request. What cannot be read is skipped with a
    /// warning (rule TR-7).
    async fn handle(&self, delivery: Delivery) {
        let Delivery {
            glob,
            channel,
            payload,
        } = delivery;
        let name = shown(&String::from_utf8_lossy(&channel), SHOWN_LOG_CHARS);
        if payload.len() > self.limit {
            tracing::warn!(
                "skipping a message on `{name}`: it has {} bytes, more than the limit of {}",
                payload.len(),
                self.limit
            );
            return;
        }
        // The pattern of the subscription, never the one of the packet (rule TR-4).
        let subscribed = String::from_utf8_lossy(glob.as_deref().unwrap_or(&channel)).into_owned();
        let globbed = glob.is_some();
        let pattern = Value::String(subscribed.clone());
        let incoming = match classify(&payload) {
            Ok(incoming) => incoming,
            Err(error) => {
                tracing::warn!(
                    "skipping a message on `{name}` that is not a packet: {}",
                    shown(&error.to_string(), SHOWN_LOG_CHARS)
                );
                return;
            }
        };
        drop(payload);
        let context = RedisContext::new(&channel);
        match incoming {
            Incoming::Event(data) => {
                self.router.event(&pattern, data, context).await;
            }
            Incoming::Request { id, data } => {
                // A glob of events only never answers: its "no handler" error could reach the caller before the
                // answer of the service that handles the channel.
                if globbed && !self.subscriptions.message_globs.contains(&subscribed) {
                    tracing::debug!(
                        "not answering a request on `{name}`: only a glob of events matches it here"
                    );
                    return;
                }
                let result = self.router.request(&pattern, data, context).await;
                self.answer(&channel, id, result).await;
            }
            Incoming::Answer => {}
            Incoming::InvalidId => tracing::warn!(
                "skipping a message on `{name}` whose id is neither a number nor a short text"
            ),
        }
    }

    /// Publishes the answer on `<channel>.reply`. Without a connection it is dropped with a warning (rule TR-9).
    async fn answer(&self, channel: &[u8], id: Value, result: Result<Value, Value>) {
        let Some(text) = answer_text(id, result, self.limit) else {
            return;
        };
        let reply = [channel, b".reply"].concat();
        let connection = self.connections.borrow().clone();
        let Some(connection) = connection.filter(|connection| !connection.is_lost()) else {
            tracing::warn!(
                "an answer is dropped: there is no connection to {}",
                self.address
            );
            return;
        };
        if let Err(error) = connection.publish(&reply, &text).await {
            tracing::warn!("an answer is dropped: {}", failure(&self.address, &error));
        }
    }
}

/// Writes the answer to a request. One above the limit, or one that cannot be written, is replaced by an internal
/// error and logged (rule TR-9). Returns `None` only when even that cannot be written.
fn answer_text(id: Value, result: Result<Value, Value>, limit: usize) -> Option<String> {
    let packet = match result {
        Ok(response) => ResponsePacket::success(Some(id.clone()), response),
        Err(error) => ResponsePacket::failure(Some(id.clone()), error),
    };
    let reason = match packet.to_text() {
        Ok(text) if text.len() <= limit => return Some(text),
        Ok(text) => format!(
            "it has {} bytes, more than the limit of {limit}",
            text.len()
        ),
        Err(error) => error.to_string(),
    };
    tracing::error!("the answer cannot be sent, the caller gets an error instead: {reason}");
    let error = json!({ "status": "error", "message": INTERNAL_ERROR });
    ResponsePacket::failure(Some(id), error).to_text().ok()
}
