//! The client side of the transport (`ClientRedis`).
//!
//! The states of a client are those of the TCP client: **idle**, **connecting** in a task of its own that every
//! caller shares, and **open** with a [`Session`]. A session never reconnects: when its connection is lost every
//! pending call fails with `Closed`, and the next call makes a new one (rule TR-13).

use std::{
    collections::HashMap,
    fmt::Write as _,
    io,
    sync::{
        Arc, Mutex, MutexGuard, PoisonError, Weak,
        atomic::{AtomicBool, AtomicU64, Ordering},
    },
    time::Duration,
};

use pravel::{ClientError, ClientTransport, Pattern, RequestPacket, ResponsePacket, Value};
use tokio::{
    sync::{oneshot, watch},
    task::JoinHandle,
    time::{Instant, sleep_until},
};

use crate::{
    address::{Address, AddressError, SHOWN_LOG_CHARS, shown},
    connection::{
        self, AbortOnDrop, Connection, Dialer, Inbox, QUEUE_BYTES, failure, is_fatal, mailbox,
        report_timer,
    },
    server::DEFAULT_MAX_MESSAGE_SIZE,
};

/// How long the subscription to a reply channel stays after its last call (rule TR-10).
const IDLE_SUBSCRIPTION: Duration = Duration::from_secs(30);

/// Sends messages over Redis Pub/Sub, compatible with NestJS's `Transport.REDIS`.
///
/// Delivery is **at most once**: `send` fails when no service listens, a request is never repeated, and an event
/// that is published while its service reconnects is lost. Use `pravel-queue` when it must not be.
pub struct RedisClient {
    address: Result<Address, AddressError>,
    max_message_size: usize,
    dialer: Option<Dialer>,
    /// Set once the warning of rule SEC-1 has been logged.
    warned: AtomicBool,
    shared: Arc<Shared>,
}

impl RedisClient {
    /// Creates a client for the Redis at `url`. Connects on first use (`ClientRedis`).
    pub fn new(url: impl Into<String>) -> Self {
        Self {
            address: Address::parse(&url.into()),
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
            dialer: None,
            warned: AtomicBool::new(false),
            shared: Arc::new(Shared {
                state: Mutex::new(State::Idle),
                attempts: AtomicU64::new(0),
            }),
        }
    }

    /// Sets the maximum size of a message in bytes, in both directions (`maxBufferSize`). Default 16 MiB.
    #[must_use]
    pub fn max_message_size(mut self, bytes: usize) -> Self {
        self.max_message_size = bytes;
        self
    }

    /// Replaces the way a connection is opened.
    #[cfg(test)]
    pub(crate) fn with_dialer(mut self, dialer: Dialer) -> Self {
        self.dialer = Some(dialer);
        self
    }

    /// Counts the requests of the open session that wait for a response.
    #[cfg(test)]
    pub(crate) fn pending_len(&self) -> usize {
        match &*self.shared.lock() {
            State::Open(session) => session.pending.len(),
            State::Idle | State::Connecting(_) => 0,
        }
    }

    /// Returns the open session, making one first when there is none. Fails with `Connect`, or with `Closed` when
    /// `close` abandoned the attempt. A caller that is dropped leaves the attempt running for the others.
    async fn open(&self) -> Result<Arc<Session>, ClientError> {
        let mut attempt = match self.join_or_start()? {
            Ok(session) => return Ok(session),
            Err(attempt) => attempt,
        };
        let finished = attempt
            .wait_for(Option::is_some)
            .await
            .map(|outcome| outcome.clone());
        match finished {
            Ok(Some(Ok(session))) => Ok(session),
            Ok(Some(Err((kind, message)))) => {
                Err(ClientError::Connect(io::Error::new(kind, message)))
            }
            // The task was aborted before it finished: by `close`, or by dropping the client.
            Ok(None) | Err(_) => Err(ClientError::Closed),
        }
    }

    /// Returns the open session, or the attempt to wait for: the one that runs, or a new one. Fails when the URL
    /// cannot be used.
    fn join_or_start(
        &self,
    ) -> Result<Result<Arc<Session>, watch::Receiver<Option<Attempted>>>, ClientError> {
        let mut state = self.shared.lock();
        match &*state {
            State::Open(session) if !session.connection.is_lost() => {
                return Ok(Ok(Arc::clone(session)));
            }
            State::Connecting(attempt) if attempt.outcome.has_changed().is_ok() => {
                return Ok(Err(attempt.outcome.clone()));
            }
            State::Idle | State::Open(_) | State::Connecting(_) => {}
        }
        let address = self
            .address
            .as_ref()
            .map_err(|_| ClientError::Connect(connection::invalid_url()))?;
        let dialer = match &self.dialer {
            Some(dialer) => Arc::clone(dialer),
            None => connection::dialer(address).map_err(ClientError::Connect)?,
        };
        if !self.warned.swap(true, Ordering::Relaxed) {
            address.warn_if_plain_password();
        }
        let id = self.shared.attempts.fetch_add(1, Ordering::Relaxed);
        let (finished, outcome) = watch::channel(None);
        let task = tokio::spawn(run_attempt(
            Arc::clone(&self.shared),
            id,
            dialer,
            address.clone(),
            self.max_message_size,
            finished,
        ));
        *state = State::Connecting(Attempt {
            id,
            outcome: outcome.clone(),
            task,
        });
        Ok(Err(outcome))
    }

    /// Writes a packet as text. Fails with `Encode` when it is above the limit.
    fn encode(&self, packet: &RequestPacket) -> Result<String, ClientError> {
        let text = packet
            .to_text()
            .map_err(|error| ClientError::Encode(Box::new(error)))?;
        if text.len() > self.max_message_size {
            return Err(ClientError::Encode(
                format!(
                    "the message has {} bytes, more than the limit of {}",
                    text.len(),
                    self.max_message_size
                )
                .into(),
            ));
        }
        Ok(text)
    }

    /// Turns an error of a command into the error of a call.
    fn command_error(&self, error: &redis::RedisError) -> ClientError {
        match &self.address {
            Ok(address) => ClientError::Connect(failure(address, error)),
            Err(_) => ClientError::Connect(connection::invalid_url()),
        }
    }
}

impl Drop for RedisClient {
    /// Aborts an attempt to connect, so that no task outlives the client. An open session ends with its last user.
    fn drop(&mut self) {
        let previous = std::mem::replace(&mut *self.shared.lock(), State::Idle);
        if let State::Connecting(attempt) = previous {
            attempt.task.abort();
        }
    }
}

impl ClientTransport for RedisClient {
    /// Connects unless it is connected.
    async fn connect(&self) -> Result<(), ClientError> {
        self.open().await.map(drop)
    }

    /// Subscribes to the reply channel, publishes the request once that is confirmed, and waits for the first packet
    /// with its id (rule TR-10). Fails with `Connect` when no service listens (rule TR-11).
    async fn send(&self, pattern: Pattern, data: Value) -> Result<Value, ClientError> {
        let id = new_id()?;
        let packet =
            RequestPacket::request(pattern.value().clone(), data, Value::String(id.clone()));
        // Before connecting: a request that cannot be sent opens nothing.
        let text = self.encode(&packet)?;
        let route = pattern.route();
        let reply = format!("{route}.reply");
        // Nothing was sent while this is set, so a lost connection is replaced once.
        let mut again = true;
        loop {
            let session = self.open().await?;
            let retry = |again: &mut bool| {
                std::mem::take(again) && !session.closing.load(Ordering::Acquire)
            };
            let Some(mut call) = session.pending.register(id.clone()) else {
                if retry(&mut again) {
                    session.fail();
                    continue;
                }
                return Err(ClientError::Closed);
            };
            let mut lost = session.connection.watch_lost();
            let subscribed = tokio::select! {
                biased;
                _ = lost.wait_for(|lost| *lost) => None,
                subscribed = Session::subscribe(&session, &reply) => Some(subscribed),
            };
            let _subscription = match subscribed {
                Some(Ok(subscription)) => subscription,
                Some(Err(error)) if !is_fatal(&error) => return Err(self.command_error(&error)),
                Some(Err(error)) => {
                    session.fail();
                    if retry(&mut again) {
                        continue;
                    }
                    return Err(self.command_error(&error));
                }
                None => {
                    session.fail();
                    if retry(&mut again) {
                        continue;
                    }
                    return Err(ClientError::Closed);
                }
            };
            let published = tokio::select! {
                biased;
                // An answer, or the loss of the connection, ends the wait for the reply of `PUBLISH`.
                reply = call.response() => return reply,
                published = session.connection.publish(route.as_bytes(), &text) => published,
            };
            return match published {
                Ok(0) => Err(ClientError::Connect(io::Error::new(
                    io::ErrorKind::NotFound,
                    format!("no service listens on `{}`", shown(route, SHOWN_LOG_CHARS)),
                ))),
                Ok(_) => call.response().await,
                Err(error) if is_fatal(&error) => {
                    session.fail();
                    Err(ClientError::Closed)
                }
                Err(error) => Err(self.command_error(&error)),
            };
        }
    }

    /// Publishes the event. It succeeds when nobody listens, which is only logged (rule TR-11).
    async fn emit(&self, pattern: Pattern, data: Value) -> Result<(), ClientError> {
        let route = pattern.route();
        let packet = RequestPacket::event(Value::String(route.to_owned()), data);
        let text = self.encode(&packet)?;
        let mut again = true;
        let session = loop {
            let session = self.open().await?;
            // Lost since it was returned: nothing was sent yet.
            if !session.connection.is_lost() {
                break session;
            }
            if !std::mem::take(&mut again) {
                return Err(ClientError::Closed);
            }
        };
        match session.connection.publish(route.as_bytes(), &text).await {
            Ok(0) => {
                tracing::debug!(
                    "no service listens on `{}`: the event is lost",
                    shown(route, SHOWN_LOG_CHARS)
                );
                Ok(())
            }
            Ok(_) => Ok(()),
            Err(error) if is_fatal(&error) => {
                session.fail();
                Err(ClientError::Closed)
            }
            Err(error) => Err(self.command_error(&error)),
        }
    }

    /// Abandons an attempt to connect, or fails pending requests and lets go of the connection (rule CL6).
    async fn close(&self) {
        let previous = std::mem::replace(&mut *self.shared.lock(), State::Idle);
        match previous {
            State::Idle => {}
            State::Connecting(attempt) => attempt.task.abort(),
            State::Open(session) => {
                session.closing.store(true, Ordering::Release);
                session.fail();
            }
        }
    }
}

/// Returns a new request id: 16 random bytes in hex, because every client reads the reply channel (rule TR-10).
fn new_id() -> Result<String, ClientError> {
    let mut bytes = [0_u8; 16];
    getrandom::fill(&mut bytes).map_err(|_| {
        ClientError::Encode("the system gives no random bytes for a request id".into())
    })?;
    let mut id = String::with_capacity(32);
    for byte in bytes {
        // Writing to a `String` cannot fail.
        let _ = write!(id, "{byte:02x}");
    }
    Ok(id)
}

/// What the client and its attempts to connect share.
struct Shared {
    state: Mutex<State>,
    /// Numbers the attempts, so that a finished one can tell whether it is still the current one.
    attempts: AtomicU64,
}

impl Shared {
    /// Locks the state. It is never held across an await, and a panic elsewhere leaves it consistent.
    fn lock(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

/// Where a client is.
enum State {
    Idle,
    Connecting(Attempt),
    Open(Arc<Session>),
}

/// An attempt to connect that runs in a task of its own.
struct Attempt {
    id: u64,
    /// Holds the result, once there is one. Callers wait on clones of it.
    outcome: watch::Receiver<Option<Attempted>>,
    task: JoinHandle<()>,
}

/// How an attempt ended, as every waiting caller sees it. The error of the system cannot be cloned.
type Attempted = Result<Arc<Session>, (io::ErrorKind, String)>;

/// Connects, then moves the client to `Open` when this attempt is still the current one, and tells the callers.
async fn run_attempt(
    shared: Arc<Shared>,
    id: u64,
    dialer: Dialer,
    address: Address,
    limit: usize,
    finished: watch::Sender<Option<Attempted>>,
) {
    let (mail, inbox) = mailbox(QUEUE_BYTES);
    let connected = Connection::open(&dialer, mail).await;
    let attempted = {
        let mut state = shared.lock();
        let current = matches!(&*state, State::Connecting(attempt) if attempt.id == id);
        if !current {
            // `close` came first; dropping `finished` tells the callers.
            return;
        }
        match connected {
            Ok(connection) => {
                let session = Session::start(connection, inbox, limit);
                *state = State::Open(Arc::clone(&session));
                Ok(session)
            }
            Err(error) => {
                *state = State::Idle;
                let error = failure(&address, &error);
                Err((error.kind(), error.to_string()))
            }
        }
    };
    finished.send_replace(Some(attempted));
}

/// The subscription to one reply channel.
#[derive(Default)]
struct Subscription {
    /// The calls that use it.
    users: usize,
    /// Set once the server has confirmed it.
    confirmed: bool,
    /// When the last call that used it ended.
    idle_since: Option<Instant>,
    /// A task waits for it to expire. There is one at most, however many calls come and go.
    expiring: bool,
}

impl Subscription {
    /// Returns when the unused subscription expires. Returns `None`, and ends the watch over it, when it is in use.
    fn expiry(&mut self) -> Option<Instant> {
        let since = self.idle_since.filter(|_| self.users == 0);
        self.expiring = since.is_some();
        since.and_then(|since| since.checked_add(IDLE_SUBSCRIPTION))
    }
}

/// One connection and the calls that use it.
struct Session {
    connection: Connection,
    pending: Arc<Pending>,
    subscriptions: Mutex<HashMap<String, Subscription>>,
    /// Held while a `SUBSCRIBE` or `UNSUBSCRIBE` runs, so that they happen in the order they were decided.
    commands: tokio::sync::Mutex<()>,
    /// Set by `close`: nobody connects again on its behalf.
    closing: AtomicBool,
    _tasks: [AbortOnDrop; 2],
}

impl Session {
    /// Starts the tasks of a session: one reads the replies, one watches the connection.
    fn start(connection: Connection, inbox: Inbox, limit: usize) -> Arc<Self> {
        let pending = Arc::new(Pending::new());
        let reader = tokio::spawn(read_replies(inbox, Arc::clone(&pending), limit));
        let watched = connection.clone();
        let failing = Arc::clone(&pending);
        let watcher = tokio::spawn(async move {
            watched.broken().await;
            failing.fail_all();
        });
        Arc::new(Self {
            connection,
            pending,
            subscriptions: Mutex::new(HashMap::new()),
            commands: tokio::sync::Mutex::new(()),
            closing: AtomicBool::new(false),
            _tasks: [
                AbortOnDrop(reader.abort_handle()),
                AbortOnDrop(watcher.abort_handle()),
            ],
        })
    }

    /// Gives up the connection and fails every pending call with `Closed`.
    fn fail(&self) {
        self.connection.mark_lost();
        self.pending.fail_all();
    }

    /// Locks the subscriptions. The lock is never held across an await.
    fn lock(&self) -> MutexGuard<'_, HashMap<String, Subscription>> {
        self.subscriptions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    /// Returns a use of the subscription to `channel`, subscribing first when there is none. Calls share it
    /// (rule TR-10). Fails when the server does not confirm it.
    async fn subscribe(session: &Arc<Self>, channel: &str) -> redis::RedisResult<SubscriptionUse> {
        // Counted before the first await, so that a cancelled call releases it.
        let confirmed = {
            let mut subscriptions = session.lock();
            let entry = subscriptions.entry(channel.to_owned()).or_default();
            entry.users = entry.users.saturating_add(1);
            entry.confirmed
        };
        let held = SubscriptionUse {
            session: Arc::clone(session),
            channel: channel.to_owned(),
        };
        if confirmed {
            return Ok(held);
        }
        let _order = session.commands.lock().await;
        if session
            .lock()
            .get(channel)
            .is_some_and(|entry| entry.confirmed)
        {
            return Ok(held);
        }
        session
            .connection
            .subscribe(std::slice::from_ref(&held.channel), false)
            .await?;
        if let Some(entry) = session.lock().get_mut(channel) {
            entry.confirmed = true;
        }
        Ok(held)
    }

    /// Ends a use. After the last one the subscription stays for 30 seconds.
    fn release(session: &Arc<Self>, channel: &str) {
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let mut subscriptions = session.lock();
        let Some(entry) = subscriptions.get_mut(channel) else {
            return;
        };
        entry.users = entry.users.saturating_sub(1);
        if entry.users > 0 {
            return;
        }
        entry.idle_since = Some(Instant::now());
        if !std::mem::replace(&mut entry.expiring, true) {
            runtime.spawn(expire(Arc::downgrade(session), channel.to_owned()));
        }
    }

    /// Returns when the unused subscription to `channel` expires. Returns `None`, and ends the watch over it, when it
    /// is in use again.
    fn expiry_of(&self, channel: &str) -> Option<Instant> {
        self.lock().get_mut(channel)?.expiry()
    }

    /// Removes the subscription to `channel` if it has expired, under one lock: a call cannot take it in between.
    /// Returns whether it was removed.
    fn remove_expired(&self, channel: &str) -> bool {
        let mut subscriptions = self.lock();
        let expired = subscriptions
            .get_mut(channel)
            .and_then(Subscription::expiry)
            .is_some_and(|at| at <= Instant::now());
        if expired {
            subscriptions.remove(channel);
        }
        expired
    }
}

/// Unsubscribes from a channel once it has stayed unused for 30 seconds.
async fn expire(session: Weak<Session>, channel: String) {
    loop {
        let Some(deadline) = session.upgrade().and_then(|s| s.expiry_of(&channel)) else {
            return;
        };
        if deadline > Instant::now() {
            sleep_until(deadline).await;
            continue;
        }
        let Some(session) = session.upgrade() else {
            return;
        };
        let _order = session.commands.lock().await;
        // Used again while the lock was waited for: look once more.
        if !session.remove_expired(&channel) {
            continue;
        }
        if !session.connection.is_lost()
            && session
                .connection
                .unsubscribe(std::slice::from_ref(&channel), false)
                .await
                .is_err()
        {
            tracing::debug!("cannot unsubscribe from a reply channel");
        }
        return;
    }
}

/// A call that uses a subscription. Ends the use when dropped.
struct SubscriptionUse {
    session: Arc<Session>,
    channel: String,
}

impl Drop for SubscriptionUse {
    /// Ends the use.
    fn drop(&mut self) {
        Session::release(&self.session, &self.channel);
    }
}

/// Delivers replies to the calls that wait for them. The first packet with an id ends its call; every later one, and
/// those for other clients, find nothing (rule TR-10).
async fn read_replies(mut inbox: Inbox, pending: Arc<Pending>, limit: usize) {
    let mut report = report_timer();
    loop {
        let delivery = tokio::select! {
            delivery = inbox.recv() => delivery,
            _ = report.tick() => {
                inbox.report_dropped();
                continue;
            }
        };
        let Some(delivery) = delivery else {
            break;
        };
        if delivery.payload.len() > limit {
            tracing::warn!(
                "skipping a reply of {} bytes, more than the limit of {limit}",
                delivery.payload.len()
            );
            continue;
        }
        let text = String::from_utf8_lossy(&delivery.payload);
        match ResponsePacket::from_text(&text) {
            Ok(packet) => {
                if let Some(Value::String(id)) = packet.id.clone() {
                    pending.complete(&id, packet.into_result());
                }
            }
            Err(error) => tracing::warn!(
                "skipping a reply that is not a packet: {}",
                shown(&error.to_string(), SHOWN_LOG_CHARS)
            ),
        }
    }
    inbox.report_dropped();
}

/// The result of one request, as the reader delivers it.
type Reply = Result<Value, ClientError>;

/// The requests that wait for a response. `None` once the connection has ended.
struct Pending {
    table: Mutex<Option<HashMap<String, oneshot::Sender<Reply>>>>,
}

impl Pending {
    /// Creates the table of a new session.
    fn new() -> Self {
        Self {
            table: Mutex::new(Some(HashMap::new())),
        }
    }

    /// Locks the table. It is never held across an await, and a panic elsewhere leaves it consistent.
    fn lock(&self) -> MutexGuard<'_, Option<HashMap<String, oneshot::Sender<Reply>>>> {
        self.table.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Adds a request. Returns `None` when the connection has ended. The entry is removed when the returned call is
    /// dropped (rule TR-12).
    fn register(self: &Arc<Self>, id: String) -> Option<PendingCall> {
        let (sender, receiver) = oneshot::channel();
        self.lock().as_mut()?.insert(id.clone(), sender);
        Some(PendingCall {
            pending: Arc::clone(self),
            id,
            receiver,
        })
    }

    /// Delivers the reply to the request `id`, if it still waits.
    fn complete(&self, id: &str, reply: Reply) {
        let sender = self.lock().as_mut().and_then(|table| table.remove(id));
        if let Some(sender) = sender {
            // The caller may have given up.
            let _ = sender.send(reply);
        }
    }

    /// Counts the requests that wait.
    #[cfg(test)]
    fn len(&self) -> usize {
        self.lock().as_ref().map_or(0, HashMap::len)
    }

    /// Takes the table. Dropping its entries wakes every caller, who finds `Closed`.
    fn fail_all(&self) {
        let table = self.lock().take();
        drop(table);
    }
}

/// A request that waits for its response. Forgets the request when dropped.
struct PendingCall {
    pending: Arc<Pending>,
    id: String,
    receiver: oneshot::Receiver<Reply>,
}

impl PendingCall {
    /// Waits for the reply. `Closed` when the connection ended first.
    async fn response(&mut self) -> Reply {
        match (&mut self.receiver).await {
            Ok(reply) => reply,
            Err(_) => Err(ClientError::Closed),
        }
    }
}

impl Drop for PendingCall {
    /// Removes the entry, so that a late response is ignored and the table does not grow.
    fn drop(&mut self) {
        if let Some(table) = self.pending.lock().as_mut() {
            table.remove(&self.id);
        }
    }
}

/// What needs the inside of a session.
#[cfg(test)]
mod tests {
    use std::sync::Barrier;

    use super::*;
    use crate::fake::{Fake, URL};

    /// A call that takes a subscription just as it expires keeps it: were it removed after the call saw it
    /// confirmed, the call would publish without a subscription and wait for ever.
    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn a_subscription_taken_as_it_expires_stays() {
        let fake = Fake::new();
        let (mail, inbox) = mailbox(QUEUE_BYTES);
        let connection = Connection::open(&fake.dialer(URL), mail).await.unwrap();
        let session = Session::start(connection, inbox, 1024);
        for round in 0..20_000_u32 {
            let long_ago = Instant::now().checked_sub(IDLE_SUBSCRIPTION * 2);
            session.lock().insert(
                "sum.reply".to_owned(),
                Subscription {
                    users: 0,
                    confirmed: true,
                    idle_since: Some(long_ago.unwrap()),
                    expiring: true,
                },
            );
            let start = Arc::new(Barrier::new(2));
            let (there, weak) = (start.clone(), Arc::downgrade(&session));
            let expiring = tokio::spawn(async move {
                there.wait();
                expire(weak, "sum.reply".to_owned()).await;
            });
            let (there, shared) = (start.clone(), Arc::clone(&session));
            let taking = tokio::spawn(async move {
                there.wait();
                // A little later from round to round, to meet every point of the expiry.
                for _ in 0..round % 200 {
                    std::hint::spin_loop();
                }
                Session::subscribe(&shared, "sum.reply").await.unwrap()
            });
            expiring.await.unwrap();
            let held = taking.await.unwrap();
            assert!(session.lock().contains_key("sum.reply"), "round {round}");
            drop(held);
        }
    }
}
