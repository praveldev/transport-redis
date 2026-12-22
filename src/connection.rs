//! One RESP3 connection, the queue of the messages it receives, and how a lost connection is noticed.
//!
//! There is no connection manager: a server and a client each reconnect themselves, because pending calls must fail
//! when their connection goes (rules TR-13 and TR-14). A connection is *lost* when the library reports it, or when a
//! command is not answered within [`RESPONSE_WAIT`] (rule TR-15); it is then never used for anything new.

use std::{
    future::Future,
    io,
    sync::{
        Arc,
        atomic::{AtomicU64, AtomicUsize, Ordering},
    },
    time::Duration,
};

use pravel::BoxFuture;
use redis::{
    AsyncConnectionConfig, Client, PushInfo, PushKind, RedisError, RedisResult, Value,
    aio::MultiplexedConnection,
    io::tcp::{TcpSettings, socket2::TcpKeepalive},
};
use tokio::{
    sync::{mpsc, watch},
    task::AbortHandle,
    time::{Instant, Interval, MissedTickBehavior, interval_at, sleep, timeout},
};

use crate::address::Address;

/// How long any command, and a connect, may wait for an answer (rule TR-15).
pub(crate) const RESPONSE_WAIT: Duration = Duration::from_secs(5);

/// How often a connection is pinged (rule TR-15).
pub(crate) const PING_EVERY: Duration = Duration::from_secs(15);

/// How many bytes of received messages may wait to be handled (rule TR-8).
pub(crate) const QUEUE_BYTES: usize = 64 * 1024 * 1024;

/// What a waiting message is counted as beyond its texts: the queue entry and the three allocations.
const MESSAGE_OVERHEAD: usize = 256;

/// How often dropped messages are reported (rule TR-8).
const REPORT_EVERY: Duration = Duration::from_secs(10);

/// Returns the TCP settings: keepalive probes after 15 idle seconds, and on Linux a connection that has sent data
/// that nobody acknowledges for 10 seconds is dropped.
pub(crate) fn tcp_settings() -> TcpSettings {
    let settings = TcpSettings::default()
        .set_keepalive(TcpKeepalive::new().with_time(Duration::from_secs(15)));
    #[cfg(target_os = "linux")]
    let settings = settings.set_user_timeout(Duration::from_secs(10));
    settings
}

/// Opens one connection with the given settings. Replaced in tests by a connection to the in-process fake.
pub(crate) type Dialer =
    Arc<dyn Fn(AsyncConnectionConfig) -> BoxFuture<'static, RedisResult<Dialed>> + Send + Sync>;

/// What a [`Dialer`] returns.
pub(crate) struct Dialed {
    /// The connection.
    pub(crate) connection: MultiplexedConnection,
    /// The task that runs it, when the library does not end that task with the connection.
    pub(crate) driver: Option<AbortOnDrop>,
}

/// Aborts a task when dropped.
pub(crate) struct AbortOnDrop(pub(crate) AbortHandle);

impl Drop for AbortOnDrop {
    /// Aborts the task, which does nothing when it has ended.
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Returns the dialer of the Redis at `address`. Fails when the Redis library cannot use the address.
pub(crate) fn dialer(address: &Address) -> Result<Dialer, io::Error> {
    if address.is_tls() && !cfg!(feature = "tls") {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "`rediss://` needs the feature `tls` of pravel-transport-redis",
        ));
    }
    let client = address
        .connection_info()
        .ok()
        .and_then(|info| Client::open(info).ok())
        .ok_or_else(invalid_url)?;
    Ok(Arc::new(move |config| {
        let client = client.clone();
        Box::pin(async move {
            let connection = client
                .get_multiplexed_async_connection_with_config(&config)
                .await?;
            Ok(Dialed {
                connection,
                driver: None,
            })
        })
    }))
}

/// The error of rule TR-X1. It says nothing about the text that could not be read.
pub(crate) fn invalid_url() -> io::Error {
    io::Error::new(
        io::ErrorKind::InvalidInput,
        "the Redis URL is not valid: it looks like `redis://user:password@host:6379`",
    )
}

/// Turns an error of the library into one that can be shown: the cause of rule TR-X3, or the text of the library
/// after it was searched for the credentials (rule SEC-2).
pub(crate) fn failure(address: &Address, error: &RedisError) -> io::Error {
    let refused_credentials = error.kind() == redis::ErrorKind::AuthenticationFailed
        || matches!(error.code(), Some("WRONGPASS" | "NOAUTH"));
    if refused_credentials {
        io::Error::new(
            io::ErrorKind::PermissionDenied,
            "the server refused the credentials",
        )
    } else if error.kind() == redis::ErrorKind::RESP3NotSupported {
        io::Error::new(io::ErrorKind::Unsupported, "needs Redis 6 or later")
    } else if error.is_connection_refusal() {
        io::Error::new(io::ErrorKind::ConnectionRefused, "connection refused")
    } else {
        let kind = if error.is_timeout() {
            io::ErrorKind::TimedOut
        } else {
            io::ErrorKind::Other
        };
        io::Error::new(kind, address.safe(&error.to_string()))
    }
}

/// Tells whether a failed command means that its connection cannot be used any more.
pub(crate) fn is_fatal(error: &RedisError) -> bool {
    error.is_io_error() || error.is_unrecoverable_error()
}

/// Waits for an answer of the server for [`RESPONSE_WAIT`] at most.
async fn answered<T>(work: impl Future<Output = RedisResult<T>>) -> RedisResult<T> {
    match timeout(RESPONSE_WAIT, work).await {
        Ok(result) => result,
        Err(_) => Err(RedisError::from(io::Error::new(
            io::ErrorKind::TimedOut,
            "the server did not answer within 5 seconds",
        ))),
    }
}

/// An open connection. Clones share it, and the last one closes it.
#[derive(Clone)]
pub(crate) struct Connection {
    inner: MultiplexedConnection,
    /// `true` once the connection is lost.
    lost: Arc<watch::Sender<bool>>,
    _driver: Option<Arc<AbortOnDrop>>,
}

impl Connection {
    /// Connects through `dialer`. Messages of the subscriptions of this connection are put into `mailbox`. Fails when
    /// the server does not accept the connection within 5 seconds.
    pub(crate) async fn open(dialer: &Dialer, mailbox: Mailbox) -> RedisResult<Self> {
        let lost = Arc::new(watch::channel(false).0);
        let reported = Arc::clone(&lost);
        let config = AsyncConnectionConfig::new()
            .set_response_timeout(None)
            .set_connection_timeout(None)
            .set_push_sender(move |push: PushInfo| {
                if push.kind == PushKind::Disconnection {
                    reported.send_replace(true);
                } else if !*reported.borrow()
                    // A lost connection may still be alive while the next one is subscribed too (rule TR-1).
                    && let Some(delivery) = Delivery::from_push(push)
                {
                    mailbox.push(delivery);
                }
                Ok::<(), redis::aio::SendError>(())
            });
        let dialed = answered(dialer(config)).await?;
        Ok(Self {
            inner: dialed.connection,
            lost,
            _driver: dialed.driver.map(Arc::new),
        })
    }

    /// Follows whether the connection is lost.
    pub(crate) fn watch_lost(&self) -> watch::Receiver<bool> {
        self.lost.subscribe()
    }

    /// Tells whether the connection is lost.
    pub(crate) fn is_lost(&self) -> bool {
        *self.lost.borrow()
    }

    /// Records that the connection must not be used any more.
    pub(crate) fn mark_lost(&self) {
        self.lost.send_replace(true);
    }

    /// Records the loss when an error says so, and returns the result as it is.
    fn checked<T>(&self, result: RedisResult<T>) -> RedisResult<T> {
        if result.as_ref().is_err_and(is_fatal) {
            self.mark_lost();
        }
        result
    }

    /// `PUBLISH`es a message and returns how many subscriptions received it.
    pub(crate) async fn publish(&self, channel: &[u8], payload: &str) -> RedisResult<i64> {
        let mut inner = self.inner.clone();
        let mut command = redis::cmd("PUBLISH");
        command.arg(channel).arg(payload);
        self.checked(answered(command.query_async(&mut inner)).await)
    }

    /// `SUBSCRIBE`s to channels, or `PSUBSCRIBE`s to globs, and resolves when the server has confirmed all of them.
    pub(crate) async fn subscribe(&self, names: &[String], glob: bool) -> RedisResult<()> {
        if names.is_empty() {
            return Ok(());
        }
        let mut inner = self.inner.clone();
        let result = if glob {
            answered(inner.psubscribe(names)).await
        } else {
            answered(inner.subscribe(names)).await
        };
        self.checked(result)
    }

    /// The opposite of [`Connection::subscribe`].
    pub(crate) async fn unsubscribe(&self, names: &[String], glob: bool) -> RedisResult<()> {
        if names.is_empty() {
            return Ok(());
        }
        let mut inner = self.inner.clone();
        let result = if glob {
            answered(inner.punsubscribe(names)).await
        } else {
            answered(inner.unsubscribe(names)).await
        };
        self.checked(result)
    }

    /// Resolves when the connection is lost. Pings it every 15 seconds, so that one that was cut without notice is
    /// noticed (rule TR-15).
    pub(crate) async fn broken(&self) {
        let mut lost = self.watch_lost();
        loop {
            tokio::select! {
                // An error means that nobody can report a loss any more, which cannot happen while `self` lives.
                _ = lost.wait_for(|lost| *lost) => return,
                () = sleep(PING_EVERY) => {}
            }
            let mut inner = self.inner.clone();
            let command = redis::cmd("PING");
            let pinged = answered(command.query_async::<Value>(&mut inner)).await;
            if pinged.is_err() {
                self.mark_lost();
                return;
            }
        }
    }
}

/// A message received on a subscription.
pub(crate) struct Delivery {
    /// The glob that matched, for a `PSUBSCRIBE`.
    pub(crate) glob: Option<Vec<u8>>,
    /// The channel it was published on.
    pub(crate) channel: Vec<u8>,
    /// The text of the message.
    pub(crate) payload: Vec<u8>,
}

impl Delivery {
    /// Returns how many bytes the message is counted as while it waits.
    fn size(&self) -> usize {
        let glob = self.glob.as_ref().map_or(0, Vec::len);
        [glob, self.channel.len(), self.payload.len()]
            .iter()
            .fold(MESSAGE_OVERHEAD, |size, part| size.saturating_add(*part))
    }

    /// Reads a `message` or `pmessage` push. Returns `None` for every other push.
    fn from_push(push: PushInfo) -> Option<Self> {
        let globbed = match push.kind {
            PushKind::Message => false,
            PushKind::PMessage => true,
            _ => return None,
        };
        let mut parts = push.data.into_iter().map(|value| match value {
            Value::BulkString(bytes) => Some(bytes),
            _ => None,
        });
        let glob = if globbed { Some(parts.next()??) } else { None };
        Some(Self {
            glob,
            channel: parts.next()??,
            payload: parts.next()??,
        })
    }
}

/// How full the queue of a [`Mailbox`] is and what did not fit.
#[derive(Default)]
struct Gauge {
    queued: AtomicUsize,
    dropped: AtomicU64,
}

/// Where the push sender of a connection puts messages. It only counts bytes and queues, so that the connection is
/// always read: Redis cuts a subscriber that does not read (rule TR-8).
#[derive(Clone)]
pub(crate) struct Mailbox {
    messages: mpsc::UnboundedSender<Delivery>,
    gauge: Arc<Gauge>,
    budget: usize,
}

/// The receiving end of a [`Mailbox`].
pub(crate) struct Inbox {
    messages: mpsc::UnboundedReceiver<Delivery>,
    gauge: Arc<Gauge>,
}

/// Creates a queue that holds about `budget` bytes of messages.
pub(crate) fn mailbox(budget: usize) -> (Mailbox, Inbox) {
    let (sender, receiver) = mpsc::unbounded_channel();
    let gauge = Arc::new(Gauge::default());
    (
        Mailbox {
            messages: sender,
            gauge: Arc::clone(&gauge),
            budget,
        },
        Inbox {
            messages: receiver,
            gauge,
        },
    )
}

impl Mailbox {
    /// Queues a message, or drops and counts it when the queue is full. A message that is alone always fits.
    fn push(&self, delivery: Delivery) {
        let size = delivery.size();
        let fits = self
            .gauge
            .queued
            .try_update(Ordering::AcqRel, Ordering::Acquire, |queued| {
                let total = queued.saturating_add(size);
                (queued == 0 || total <= self.budget).then_some(total)
            });
        if fits.is_err() {
            self.gauge.dropped.fetch_add(1, Ordering::Relaxed);
            return;
        }
        // The receiver is gone when the server or the client has ended: nobody wants the message then.
        let _ = self.messages.send(delivery);
    }
}

impl Inbox {
    /// Waits for the next message. Returns `None` when every mailbox is gone. Cancel safe.
    pub(crate) async fn recv(&mut self) -> Option<Delivery> {
        let delivery = self.messages.recv().await?;
        self.gauge
            .queued
            .fetch_sub(delivery.size(), Ordering::AcqRel);
        Some(delivery)
    }

    /// Logs one warning that counts the messages dropped since the last call, if there are any.
    pub(crate) fn report_dropped(&self) {
        let dropped = self.gauge.dropped.swap(0, Ordering::Relaxed);
        if dropped > 0 {
            tracing::warn!(
                "{dropped} messages from Redis were dropped: more arrived than could be handled"
            );
        }
    }
}

/// Returns the timer of [`Inbox::report_dropped`].
pub(crate) fn report_timer() -> Interval {
    let mut timer = interval_at(Instant::now() + REPORT_EVERY, REPORT_EVERY);
    timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
    timer
}
