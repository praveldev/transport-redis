//! A Redis that lives in the process of a test: RESP3 with the commands the transport sends. A test can close its
//! connections, make them silent, refuse new ones and hold back the confirmation of a subscription.

use std::{
    collections::{BTreeSet, HashMap},
    io,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

use redis::aio::MultiplexedConnection;
use tokio::{
    io::{AsyncBufReadExt, AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::{mpsc, watch},
    task::AbortHandle,
    time::Instant,
};

use crate::{
    address::Address,
    connection::{AbortOnDrop, Dialed, Dialer},
};

/// The URL tests use for the fake.
pub(crate) const URL: &str = "redis://fake";

/// The fake server. Clones share it.
#[derive(Clone)]
pub(crate) struct Fake {
    state: Arc<Mutex<State>>,
    changed: Arc<watch::Sender<u64>>,
}

/// One connection as the fake sees it.
struct Peer {
    out: mpsc::UnboundedSender<Vec<u8>>,
    channels: BTreeSet<String>,
    globs: BTreeSet<String>,
    /// A silent connection reads nothing more and answers nothing.
    silent: bool,
    tasks: Vec<AbortHandle>,
}

/// Everything the fake holds.
#[derive(Default)]
pub(crate) struct State {
    next: u64,
    peers: HashMap<u64, Peer>,
    /// The password `HELLO` asks for.
    pub(crate) password: Option<String>,
    /// New connections are refused.
    pub(crate) refuse: bool,
    /// New connections never open and never fail.
    pub(crate) hang: bool,
    /// `HELLO` is unknown, as before Redis 6.
    pub(crate) old: bool,
    /// Confirmations of subscriptions are kept back.
    pub(crate) hold: bool,
    held: Vec<(u64, Vec<u8>)>,
    /// Every command received, as texts.
    pub(crate) log: Vec<Vec<String>>,
    /// When each connection was attempted.
    pub(crate) dials: Vec<Instant>,
    taps: Vec<(String, mpsc::UnboundedSender<String>)>,
}

impl State {
    /// Counts the commands of a name.
    pub(crate) fn count(&self, name: &str) -> usize {
        self.log
            .iter()
            .filter(|command| command.first().is_some_and(|first| first == name))
            .count()
    }

    /// Counts the subscriptions to a channel or a glob.
    pub(crate) fn subscribers(&self, name: &str) -> usize {
        self.peers
            .values()
            .filter(|peer| peer.channels.contains(name) || peer.globs.contains(name))
            .count()
    }

    /// Counts the open connections.
    pub(crate) fn connections(&self) -> usize {
        self.peers.len()
    }

    /// Sends a message to every subscription and tap of a channel, and returns how many there were.
    fn deliver(&mut self, channel: &str, payload: &str) -> usize {
        let mut receivers = 0;
        for peer in self.peers.values() {
            if peer.channels.contains(channel) {
                let _ = peer.out.send(push(&["message", channel, payload]));
                receivers += 1;
            }
            for glob in &peer.globs {
                if matches(glob, channel) {
                    let _ = peer.out.send(push(&["pmessage", glob, channel, payload]));
                    receivers += 1;
                }
            }
        }
        for (tapped, sender) in &self.taps {
            if tapped == channel && sender.send(payload.to_owned()).is_ok() {
                receivers += 1;
            }
        }
        receivers
    }
}

/// Tells whether a glob of `*` wildcards matches a text.
fn matches(glob: &str, text: &str) -> bool {
    match glob.split_once('*') {
        None => glob == text,
        Some((prefix, rest)) => text.strip_prefix(prefix).is_some_and(|tail| {
            (0..=tail.len()).any(|at| tail.get(at..).is_some_and(|end| matches(rest, end)))
        }),
    }
}

/// Writes a bulk string.
fn bulk(text: &str) -> String {
    format!("${}\r\n{text}\r\n", text.len())
}

/// Writes a push of texts.
fn push(parts: &[&str]) -> Vec<u8> {
    let mut out = format!(">{}\r\n", parts.len());
    for part in parts {
        out.push_str(&bulk(part));
    }
    out.into_bytes()
}

/// Reads one command: an array of bulk strings. `None` at the end of the connection.
async fn command<R: AsyncRead + Unpin>(reader: &mut BufReader<R>) -> Option<Vec<String>> {
    /// Reads a line that starts with `mark` and returns the number after it.
    async fn number<R: AsyncRead + Unpin>(reader: &mut BufReader<R>, mark: char) -> Option<usize> {
        let mut line = String::new();
        reader.read_line(&mut line).await.ok()?;
        line.trim_end().strip_prefix(mark)?.parse().ok()
    }
    let parts = number(reader, '*').await?;
    let mut out = Vec::with_capacity(parts);
    for _ in 0..parts {
        let length = number(reader, '$').await?;
        let mut bytes = vec![0; length + 2];
        reader.read_exact(&mut bytes).await.ok()?;
        bytes.truncate(length);
        out.push(String::from_utf8_lossy(&bytes).into_owned());
    }
    Some(out)
}

impl Fake {
    /// Creates an empty fake.
    pub(crate) fn new() -> Self {
        Self {
            state: Arc::new(Mutex::new(State::default())),
            changed: Arc::new(watch::channel(0).0),
        }
    }

    /// Locks the state.
    pub(crate) fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// Wakes those who wait for a change.
    fn touch(&self) {
        self.changed.send_modify(|version| *version += 1);
    }

    /// Waits until the state satisfies `done`.
    pub(crate) async fn until(&self, done: impl Fn(&State) -> bool) {
        let mut changed = self.changed.subscribe();
        loop {
            if done(&self.state()) {
                return;
            }
            changed.changed().await.unwrap();
        }
    }

    /// Returns a dialer that signs in as `url` says and reaches this fake through a pipe in memory.
    pub(crate) fn dialer(&self, url: &str) -> Dialer {
        let settings = Address::parse(url)
            .unwrap()
            .connection_info()
            .unwrap()
            .redis_settings()
            .clone();
        let fake = self.clone();
        Arc::new(move |config| {
            let (fake, settings) = (fake.clone(), settings.clone());
            Box::pin(async move {
                let (refuse, hang) = {
                    let mut state = fake.state();
                    state.dials.push(Instant::now());
                    (state.refuse, state.hang)
                };
                fake.touch();
                if refuse {
                    return Err(io::Error::from(io::ErrorKind::ConnectionRefused).into());
                }
                if hang {
                    std::future::pending::<()>().await;
                }
                let (near, far) = tokio::io::duplex(64 * 1024);
                fake.serve(far);
                let (connection, driver) =
                    MultiplexedConnection::new_with_config(&settings, near, config).await?;
                let driver = AbortOnDrop(tokio::spawn(driver).abort_handle());
                Ok(Dialed {
                    connection,
                    driver: Some(driver),
                })
            })
        })
    }

    /// Accepts real TCP connections on a port chosen by the system, and returns it.
    pub(crate) async fn listen(&self) -> u16 {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        let fake = self.clone();
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                fake.serve(stream);
            }
        });
        port
    }

    /// Serves one connection in two tasks.
    fn serve(&self, stream: impl AsyncRead + AsyncWrite + Send + 'static) {
        let (read, mut write) = tokio::io::split(stream);
        let (out, mut queue) = mpsc::unbounded_channel::<Vec<u8>>();
        let writer = tokio::spawn(async move {
            while let Some(bytes) = queue.recv().await {
                if write.write_all(&bytes).await.is_err() {
                    break;
                }
            }
        });
        let id = {
            let mut state = self.state();
            state.next += 1;
            let id = state.next;
            state.peers.insert(
                id,
                Peer {
                    out,
                    channels: BTreeSet::new(),
                    globs: BTreeSet::new(),
                    silent: false,
                    tasks: vec![writer.abort_handle()],
                },
            );
            id
        };
        let fake = self.clone();
        let reader = tokio::spawn(async move {
            let mut reader = BufReader::new(read);
            while let Some(words) = command(&mut reader).await {
                fake.obey(id, words);
                fake.touch();
            }
            fake.state().peers.remove(&id);
            fake.touch();
        });
        if let Some(peer) = self.state().peers.get_mut(&id) {
            peer.tasks.push(reader.abort_handle());
        }
    }

    /// Runs one command of a connection.
    fn obey(&self, id: u64, words: Vec<String>) {
        let mut state = self.state();
        state.log.push(words.clone());
        let Some(peer) = state.peers.get(&id) else {
            return;
        };
        if peer.silent {
            return;
        }
        let out = peer.out.clone();
        let reply = |text: &str| {
            let _ = out.send(text.as_bytes().to_vec());
        };
        let name = words.first().map(String::as_str).unwrap_or_default();
        match name {
            "HELLO" if state.old => reply("-ERR unknown command `HELLO`, with args\r\n"),
            "HELLO" => match &state.password {
                Some(password) if words.last() != Some(password) => {
                    reply("-WRONGPASS invalid username-password pair or user is disabled.\r\n");
                }
                _ => reply("%1\r\n+proto\r\n:3\r\n"),
            },
            "CLIENT" => reply("+OK\r\n"),
            "PING" => reply("+PONG\r\n"),
            "SUBSCRIBE" | "PSUBSCRIBE" | "UNSUBSCRIBE" | "PUNSUBSCRIBE" => {
                let kind = name.to_ascii_lowercase();
                let hold = state.hold;
                let mut confirmations = Vec::new();
                if let Some(peer) = state.peers.get_mut(&id) {
                    for channel in words.iter().skip(1) {
                        match name {
                            "SUBSCRIBE" => peer.channels.insert(channel.clone()),
                            "PSUBSCRIBE" => peer.globs.insert(channel.clone()),
                            "UNSUBSCRIBE" => peer.channels.remove(channel),
                            _ => peer.globs.remove(channel),
                        };
                        let count = peer.channels.len() + peer.globs.len();
                        let text = format!(">3\r\n{}{}:{count}\r\n", bulk(&kind), bulk(channel));
                        confirmations.push(text.into_bytes());
                    }
                }
                for confirmation in confirmations {
                    if hold {
                        state.held.push((id, confirmation));
                    } else {
                        let _ = out.send(confirmation);
                    }
                }
            }
            "PUBLISH" => {
                let channel = words.get(1).cloned().unwrap_or_default();
                let payload = words.get(2).cloned().unwrap_or_default();
                let receivers = state.deliver(&channel, &payload);
                reply(&format!(":{receivers}\r\n"));
            }
            _ => reply("-ERR unknown command\r\n"),
        }
    }

    /// Publishes as another client would, and returns how many received the message.
    pub(crate) fn publish(&self, channel: &str, payload: &str) -> usize {
        self.state().deliver(channel, payload)
    }

    /// Returns what is published on a channel from now on. It counts as a subscriber.
    pub(crate) fn tap(&self, channel: &str) -> mpsc::UnboundedReceiver<String> {
        let (sender, receiver) = mpsc::unbounded_channel();
        self.state().taps.push((channel.to_owned(), sender));
        receiver
    }

    /// Sends the confirmations that were kept back, and keeps no more.
    pub(crate) fn release(&self) {
        let mut state = self.state();
        state.hold = false;
        for (id, confirmation) in std::mem::take(&mut state.held) {
            if let Some(peer) = state.peers.get(&id) {
                let _ = peer.out.send(confirmation);
            }
        }
    }

    /// Closes every connection.
    pub(crate) fn cut(&self) {
        for (_, peer) in self.state().peers.drain() {
            for task in peer.tasks {
                task.abort();
            }
        }
        self.touch();
    }

    /// Makes every open connection answer nothing, while it keeps its subscriptions and receives their messages.
    pub(crate) fn mute(&self) {
        for peer in self.state().peers.values_mut() {
            peer.silent = true;
        }
        self.touch();
    }

    /// Makes every open connection silent. Its subscriptions are forgotten; new connections work.
    pub(crate) fn silence(&self) {
        for peer in self.state().peers.values_mut() {
            peer.silent = true;
            peer.channels.clear();
            peer.globs.clear();
        }
        self.touch();
    }
}
