//! The rules of the transport, against the in-process fake. Time is paused: the waits of
//! the transport pass at once, and nothing depends on the speed of the machine.

use std::{
    cell::{Cell, RefCell},
    fmt::{self, Write},
    sync::{Arc, Once},
    time::Duration,
};

use pravel::{
    AppError, ClientError, ClientProxy, ClientTransport, Controller, ControllerBuilder,
    ExceptionBody, Module, ModuleBuilder, Pattern, Result, RpcException, ShutdownHandle, Value,
    create_microservice, event_pattern, message_pattern, payload, rpc_context,
};
use serde_json::json;
use tokio::{
    sync::{Semaphore, mpsc},
    task::{JoinHandle, yield_now},
    time::{Instant, sleep, timeout},
};
use tracing::{
    Event, Level, Metadata, Subscriber,
    field::{Field, Visit},
    span,
};

use crate::{
    RedisClient, RedisContext, RedisServer,
    fake::{Fake, URL},
};

thread_local! {
    /// What the handlers of the current test saw. Each test runs on its own thread, and so do its tasks.
    static SEEN: RefCell<Vec<String>> = const { RefCell::new(Vec::new()) };
    /// The events logged by the current test.
    static LOG: RefCell<Vec<(Level, String)>> = const { RefCell::new(Vec::new()) };
    /// Handlers that wait take a permit from it.
    static GATE: Arc<Semaphore> = Arc::new(Semaphore::new(0));
    /// How many gated handlers run now, and the most that ran at once.
    static RUNNING: Cell<(usize, usize)> = const { Cell::new((0, 0)) };
}

/// Records what a handler saw.
fn record(event: impl Into<String>) {
    SEEN.with_borrow_mut(|seen| seen.push(event.into()));
}

/// Returns what the handlers saw, sorted, and forgets it.
fn take_seen() -> Vec<String> {
    let mut seen = SEEN.take();
    seen.sort();
    seen
}

/// Lets `count` waiting handlers go.
fn release(count: usize) {
    GATE.with(|gate| gate.add_permits(count));
}

/// Returns the messages logged so far at a level.
fn logged(level: Level) -> Vec<String> {
    LOG.with_borrow(|log| {
        log.iter()
            .filter(|(logged, _)| *logged == level)
            .map(|(_, message)| message.clone())
            .collect()
    })
}

/// Returns everything logged so far.
fn everything_logged() -> String {
    LOG.with_borrow(|log| format!("{log:?}"))
}

/// Writes the message of an event as text.
struct Text(String);

impl Visit for Text {
    /// Appends the message as it is and every other field as `name=value`.
    fn record_debug(&mut self, field: &Field, value: &dyn fmt::Debug) {
        let _ = if field.name() == "message" {
            write!(self.0, "{value:?}")
        } else {
            write!(self.0, " {}={value:?}", field.name())
        };
    }
}

/// The global subscriber of the tests: keeps every event in the list of its thread.
struct Recorder;

impl Subscriber for Recorder {
    /// Accepts every event.
    fn enabled(&self, _metadata: &Metadata<'_>) -> bool {
        true
    }

    /// Gives every span the same id: spans are not looked at.
    fn new_span(&self, _span: &span::Attributes<'_>) -> span::Id {
        span::Id::from_u64(1)
    }

    /// Ignores recorded values of spans.
    fn record(&self, _span: &span::Id, _values: &span::Record<'_>) {}

    /// Ignores the relations between spans.
    fn record_follows_from(&self, _span: &span::Id, _follows: &span::Id) {}

    /// Keeps the event.
    fn event(&self, event: &Event<'_>) {
        let mut text = Text(String::new());
        event.record(&mut text);
        // A thread that is ending has no list any more.
        let _ = LOG.try_with(|log| log.borrow_mut().push((*event.metadata().level(), text.0)));
    }

    /// Ignores entering a span.
    fn enter(&self, _span: &span::Id) {}

    /// Ignores leaving a span.
    fn exit(&self, _span: &span::Id) {}
}

/// Installs the subscriber once for the whole process.
fn capture() {
    static INSTALLED: Once = Once::new();
    INSTALLED.call_once(|| {
        let _ = tracing::subscriber::set_global_default(Recorder);
    });
}

/// The service of most tests.
struct Service;

impl Module for Service {
    type Imports = ();

    /// Creates the module.
    async fn create((): ()) -> Result<Self> {
        Ok(Self)
    }

    /// Declares the controller.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.controller(self, ());
    }
}

impl Controller for Service {
    type Injectables = ();

    /// Declares one handler per behaviour.
    fn routes((): ()) -> ControllerBuilder<Self> {
        ControllerBuilder::new("")
            .route(
                message_pattern("sum")
                    .params((payload().to::<Vec<i64>>(),))
                    .handler(Self::sum),
            )
            .route(message_pattern(json!({"cmd": "sum"})).handler(Self::one))
            .route(
                message_pattern("echo")
                    .params((payload(),))
                    .handler(Self::echo),
            )
            .route(
                message_pattern("gated")
                    .params((payload(),))
                    .handler(Self::gated),
            )
            .route(
                message_pattern("big")
                    .params((payload().to::<usize>(),))
                    .handler(Self::big),
            )
            .route(
                message_pattern("ctx")
                    .params((rpc_context::<RedisContext>(),))
                    .handler(Self::ctx),
            )
            .route(message_pattern("refused").handler(Self::refused))
            .route(
                event_pattern("seen")
                    .params((payload(),))
                    .handler(Self::seen),
            )
    }
}

impl Service {
    /// Adds numbers.
    async fn sum(self: Arc<Self>, numbers: Vec<i64>) -> Result<i64> {
        record(format!("sum {numbers:?}"));
        Ok(numbers.iter().sum())
    }

    /// Answers for the object pattern.
    async fn one(self: Arc<Self>) -> Result<i64> {
        Ok(1)
    }

    /// Returns its payload.
    async fn echo(self: Arc<Self>, data: Value) -> Result<Value> {
        Ok(data)
    }

    /// Waits for the gate and returns its payload.
    async fn gated(self: Arc<Self>, data: Value) -> Result<Value> {
        let (now, most) = RUNNING.get();
        RUNNING.set((now + 1, most.max(now + 1)));
        record(format!("start {data}"));
        if let Ok(permit) = GATE.with(Arc::clone).acquire().await {
            permit.forget();
        }
        let (now, most) = RUNNING.get();
        RUNNING.set((now - 1, most));
        Ok(data)
    }

    /// Returns a text of the given number of bytes.
    async fn big(self: Arc<Self>, size: usize) -> Result<String> {
        Ok("x".repeat(size))
    }

    /// Returns the channel of the message.
    async fn ctx(self: Arc<Self>, context: RedisContext) -> Result<String> {
        Ok(context.get_channel().to_owned())
    }

    /// Fails with a text.
    async fn refused(self: Arc<Self>) -> Result<()> {
        Err(RpcException::new("no").into())
    }

    /// Records its payload.
    async fn seen(self: Arc<Self>, data: Value) -> Result<()> {
        record(format!("seen {data}"));
        Ok(())
    }
}

/// A service whose patterns are globs that overlap.
struct Globs;

impl Module for Globs {
    type Imports = ();

    /// Creates the module.
    async fn create((): ()) -> Result<Self> {
        Ok(Self)
    }

    /// Declares the controller.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.controller(self, ());
    }
}

impl Controller for Globs {
    type Injectables = ();

    /// Declares two event globs, two message globs and an object pattern.
    fn routes((): ()) -> ControllerBuilder<Self> {
        ControllerBuilder::new("")
            .route(
                event_pattern("orders.*")
                    .params((rpc_context::<RedisContext>(),))
                    .handler(Self::all),
            )
            .route(event_pattern("orders.new*").handler(Self::new_ones))
            .route(message_pattern("ask.*").handler(Self::first))
            .route(message_pattern("ask.o*").handler(Self::second))
            .route(message_pattern(json!({"cmd": "*"})).handler(Self::object))
    }
}

impl Globs {
    /// Records the channel.
    async fn all(self: Arc<Self>, context: RedisContext) -> Result<()> {
        record(format!("all {}", context.get_channel()));
        Ok(())
    }

    /// Records that it ran.
    async fn new_ones(self: Arc<Self>) -> Result<()> {
        record("new");
        Ok(())
    }

    /// Answers 1.
    async fn first(self: Arc<Self>) -> Result<i64> {
        Ok(1)
    }

    /// Answers 2.
    async fn second(self: Arc<Self>) -> Result<i64> {
        Ok(2)
    }

    /// Answers 3.
    async fn object(self: Arc<Self>) -> Result<i64> {
        Ok(3)
    }
}

/// An application that listens in the background.
struct Running {
    handle: ShutdownHandle,
    task: JoinHandle<std::result::Result<(), AppError>>,
}

impl Running {
    /// Shuts the application down and waits for `listen`.
    async fn stop(self) {
        self.handle.shutdown();
        self.task.await.unwrap().unwrap();
    }
}

/// Starts a module on the fake and waits until it listens.
async fn start<M: Module>(fake: &Fake, server: RedisServer) -> Running {
    capture();
    let server = server.with_dialer(fake.dialer(URL));
    let service = create_microservice::<M>(server).await.unwrap();
    let handle = service.shutdown_handle();
    let listening = listening_lines();
    let task = tokio::spawn(service.listen());
    wait_until(|| listening_lines() > listening).await;
    Running { handle, task }
}

/// Counts the lines of rule TR-17.
fn listening_lines() -> usize {
    logged(Level::INFO)
        .iter()
        .filter(|line| line.starts_with("microservice listening on "))
        .count()
}

/// Starts `Service` with the default settings.
async fn serve(fake: &Fake) -> Running {
    start::<Service>(fake, RedisServer::new(URL)).await
}

/// Waits until `done`, at most ten minutes of paused time.
async fn wait_until(done: impl Fn() -> bool) {
    timeout(Duration::from_secs(600), async {
        while !done() {
            sleep(Duration::from_millis(1)).await;
        }
    })
    .await
    .unwrap();
}

/// Lets every task that can run do so.
async fn settle() {
    for _ in 0..50 {
        yield_now().await;
    }
    sleep(Duration::from_millis(1)).await;
}

/// Creates a client of the fake.
fn client(fake: &Fake) -> Arc<RedisClient> {
    capture();
    Arc::new(RedisClient::new(URL).with_dialer(fake.dialer(URL)))
}

/// Sends a request in a task of its own.
fn call(
    client: &Arc<RedisClient>,
    pattern: &'static str,
    data: Value,
) -> JoinHandle<std::result::Result<Value, ClientError>> {
    let client = Arc::clone(client);
    tokio::spawn(async move { client.send(Pattern::from(pattern), data).await })
}

/// Reads the next message of a tap as JSON.
async fn next(tap: &mut mpsc::UnboundedReceiver<String>) -> Value {
    let text = timeout(Duration::from_secs(600), tap.recv())
        .await
        .unwrap()
        .unwrap();
    serde_json::from_str(&text).unwrap()
}

/// TR-2, TR-3, TR-4: a round trip; the channel is the route, without a prefix, and a request has the pattern as
/// given.
#[tokio::test(start_paused = true)]
async fn tr2_tr3_tr4_round_trip() {
    let fake = Fake::new();
    let running = serve(&fake).await;
    assert_eq!(fake.state().subscribers("sum"), 1);
    assert_eq!(fake.state().subscribers(r#"{"cmd":"sum"}"#), 1);
    let client = client(&fake);
    let proxy: ClientProxy<()> =
        ClientProxy::new(RedisClient::new(URL).with_dialer(fake.dialer(URL)));
    let sum: i64 = proxy.send("sum", vec![1, 2, 3]).await.unwrap();
    assert_eq!(sum, 6);
    let mut tap = fake.tap(r#"{"cmd":"sum"}"#);
    let one = client
        .send(Pattern::from(json!({"cmd": "sum"})), Value::Null)
        .await;
    assert_eq!(one.unwrap(), json!(1));
    let packet = next(&mut tap).await;
    assert_eq!(packet["pattern"], json!({"cmd": "sum"}));
    assert_eq!(packet.as_object().unwrap().len(), 3);
    let mut tap = fake.tap("seen");
    client.emit(Pattern::from("seen"), json!(5)).await.unwrap();
    assert_eq!(next(&mut tap).await, json!({"pattern": "seen", "data": 5}));
    wait_until(|| SEEN.with_borrow(|seen| seen.contains(&"seen 5".to_owned()))).await;
    let refused = client.send(Pattern::from("refused"), Value::Null).await;
    match refused {
        Err(ClientError::Remote(error)) => assert_eq!(
            error.get_error(),
            &ExceptionBody::Json(json!({"status": "error", "message": "no"}))
        ),
        other => panic!("{other:?}"),
    }
    let channel = client.send(Pattern::from("ctx"), Value::Null).await;
    assert_eq!(channel.unwrap(), json!("ctx"));
    running.stop().await;
}

/// TR-1: what is published while nobody is subscribed is lost.
#[tokio::test(start_paused = true)]
async fn tr1_at_most_once() {
    let fake = Fake::new();
    client(&fake)
        .emit(Pattern::from("seen"), json!("early"))
        .await
        .unwrap();
    let running = serve(&fake).await;
    settle().await;
    assert!(take_seen().is_empty());
    running.stop().await;
}

/// TR-4: `listen` resolves once every subscription is confirmed, and the pattern of the subscription chooses the
/// handler, not the one of the packet.
#[tokio::test(start_paused = true)]
async fn tr4_confirmed_and_bound_to_the_channel() {
    capture();
    let fake = Fake::new();
    fake.state().hold = true;
    let server = RedisServer::new(URL).with_dialer(fake.dialer(URL));
    let service = create_microservice::<Service>(server).await.unwrap();
    let handle = service.shutdown_handle();
    let task = tokio::spawn(service.listen());
    fake.until(|state| state.count("SUBSCRIBE") == 1).await;
    sleep(Duration::from_secs(1)).await;
    assert_eq!(listening_lines(), 0);
    fake.release();
    wait_until(|| listening_lines() == 1).await;
    let subscribed = fake
        .state()
        .log
        .iter()
        .find(|c| c[0] == "SUBSCRIBE")
        .cloned();
    assert_eq!(subscribed.unwrap().len(), 9);
    let mut tap = fake.tap("sum.reply");
    fake.publish("sum", r#"{"pattern":"echo","data":[2,3],"id":"a"}"#);
    assert_eq!(next(&mut tap).await["response"], json!(5));
    handle.shutdown();
    task.await.unwrap().unwrap();
}

/// TR-5: with `wildcards` an event reaches every handler whose glob matches, every matching message handler
/// answers, a glob of events only stays silent for a request, and an object pattern is no glob.
#[tokio::test(start_paused = true)]
async fn tr5_wildcards() {
    let fake = Fake::new();
    let running = start::<Globs>(&fake, RedisServer::new(URL).wildcards(true)).await;
    assert_eq!(fake.state().count("PSUBSCRIBE"), 1);
    assert_eq!(fake.state().count("SUBSCRIBE"), 1);
    assert_eq!(fake.publish("orders.new", r#"{"pattern":"x","data":1}"#), 2);
    settle().await;
    assert_eq!(take_seen(), ["all orders.new", "new"]);
    let mut tap = fake.tap("ask.one.reply");
    fake.publish("ask.one", r#"{"pattern":"ask.one","data":1,"id":"a"}"#);
    let mut answers = [
        next(&mut tap).await["response"].as_i64().unwrap(),
        next(&mut tap).await["response"].as_i64().unwrap(),
    ];
    answers.sort_unstable();
    assert_eq!(answers, [1, 2]);
    let mut silent = fake.tap("orders.x.reply");
    fake.publish("orders.x", r#"{"pattern":"orders.x","data":1,"id":"b"}"#);
    settle().await;
    assert!(silent.try_recv().is_err());
    running.stop().await;
    assert_eq!(fake.state().count("PUNSUBSCRIBE"), 1);

    let running = start::<Globs>(&fake, RedisServer::new(URL)).await;
    assert_eq!(fake.publish("orders.new", r#"{"data":1}"#), 0);
    assert_eq!(fake.publish("orders.*", r#"{"data":1}"#), 1);
    running.stop().await;
}

/// A service that listens to a whole family of channels, as an audit would, and answers none of them.
struct Audit;

impl Module for Audit {
    type Imports = ();

    /// Creates the module.
    async fn create((): ()) -> Result<Self> {
        Ok(Self)
    }

    /// Declares the controller.
    fn configure(self: &Arc<Self>, module: &mut ModuleBuilder) {
        module.controller(self, ());
    }
}

impl Controller for Audit {
    type Injectables = ();

    /// Declares one glob of events.
    fn routes((): ()) -> ControllerBuilder<Self> {
        ControllerBuilder::new("").route(event_pattern("log.*").handler(Self::all))
    }
}

impl Audit {
    /// Does nothing.
    async fn all(self: Arc<Self>) -> Result<()> {
        Ok(())
    }
}

/// TR-5: a glob of events never answers a request, also when the server has no message handler at all, so that
/// its error cannot win over the answer of the service that handles the channel. An exact channel keeps answering.
#[tokio::test(start_paused = true)]
async fn tr5_a_glob_of_events_never_answers() {
    let fake = Fake::new();
    let running = start::<Audit>(&fake, RedisServer::new(URL).wildcards(true)).await;
    let mut tap = fake.tap("log.x.reply");
    fake.publish("log.x", r#"{"pattern":"log.x","data":1,"id":"a"}"#);
    settle().await;
    assert!(tap.try_recv().is_err());
    assert_eq!(logged(Level::DEBUG).len(), 1);
    running.stop().await;

    let running = serve(&fake).await;
    let mut tap = fake.tap("seen.reply");
    fake.publish("seen", r#"{"pattern":"seen","data":1,"id":"b"}"#);
    assert_eq!(next(&mut tap).await["id"], json!("b"));
    running.stop().await;
}

/// TR-8: the channel and what holds a message count too, so that empty messages cannot queue without bound.
#[tokio::test(start_paused = true)]
async fn tr8_empty_messages_are_bounded() {
    let fake = Fake::new();
    let server = RedisServer::new(URL)
        .max_concurrent_messages(1)
        .with_queue_bytes(4096);
    let running = start::<Service>(&fake, server).await;
    fake.publish("gated", r#"{"pattern":"gated","data":0,"id":"a"}"#);
    settle().await;
    for _ in 0..1000 {
        fake.publish("seen", "");
    }
    settle().await;
    sleep(Duration::from_secs(11)).await;
    let dropped = logged(Level::WARN);
    assert_eq!(dropped.len(), 1, "{dropped:?}");
    assert!(dropped[0].ends_with("were dropped: more arrived than could be handled"));
    release(1);
    running.stop().await;
}

/// TR-1, TR-14: a connection that counts as lost but is still alive delivers nothing, so that an event published
/// while the new one is subscribed runs once.
#[tokio::test(start_paused = true)]
async fn tr1_a_lost_connection_delivers_nothing() {
    let fake = Fake::new();
    let running = serve(&fake).await;
    fake.state().hold = true;
    fake.mute();
    wait_until(|| fake.state().subscribers("seen") == 2).await;
    assert_eq!(fake.publish("seen", r#"{"pattern":"seen","data":1}"#), 2);
    fake.release();
    settle().await;
    assert_eq!(take_seen(), ["seen 1"]);
    running.stop().await;
}

/// TR-6, TR-3: packets written by hand as NestJS sends them; the answer goes to `<channel>.reply`.
#[tokio::test(start_paused = true)]
async fn tr6_packets_of_nestjs() {
    let fake = Fake::new();
    let running = serve(&fake).await;
    let mut tap = fake.tap("sum.reply");
    fake.publish("sum", r#"{"pattern":"sum","data":[1,2],"id":"x1"}"#);
    assert_eq!(
        next(&mut tap).await,
        json!({"id": "x1", "response": 3, "isDisposed": true})
    );
    // Answers of others are skipped, with or without the other fields of a packet.
    fake.publish("sum", r#"{"id":"x1","response":1}"#);
    fake.publish("sum", r#"{"id":"x1","isDisposed":true}"#);
    fake.publish(
        "sum",
        r#"{"id":"x1","err":"bad","pattern":"sum","data":[9]}"#,
    );
    settle().await;
    assert!(tap.try_recv().is_err());
    assert_eq!(take_seen(), ["sum [1, 2]"]);
    fake.publish("seen", r#"{"pattern":"seen","data":1}"#);
    fake.publish("seen", r#"{"pattern":"seen","data":2,"id":null}"#);
    fake.publish("seen", r#"{"other":3}"#);
    fake.publish("seen", "4");
    settle().await;
    assert_eq!(
        take_seen(),
        ["seen 1", "seen 2", "seen 4", r#"seen {"other":3}"#]
    );
    // A request on a channel of events only is answered as NestJS does.
    let mut tap = fake.tap("seen.reply");
    fake.publish("seen", r#"{"pattern":"seen","data":1,"id":7}"#);
    let answer = next(&mut tap).await;
    assert_eq!(answer["id"], json!(7));
    assert!(
        answer["err"]
            .as_str()
            .unwrap()
            .starts_with("There is no matching")
    );
    running.stop().await;
}

/// TR-7: what is not JSON, has an invalid id or is too large is skipped with a warning; the connection goes on.
#[tokio::test(start_paused = true)]
async fn tr7_skipped_messages() {
    let fake = Fake::new();
    let running = start::<Service>(&fake, RedisServer::new(URL).max_message_size(100)).await;
    let mut tap = fake.tap("echo.reply");
    fake.publish("echo", "{nonsense");
    fake.publish("echo", r#"{"pattern":"echo","data":1,"id":{}}"#);
    let large = format!(
        r#"{{"pattern":"echo","data":"{}","id":"a"}}"#,
        "y".repeat(100)
    );
    fake.publish("echo", &large);
    fake.publish("echo", r#"{"pattern":"echo","data":1,"id":"b"}"#);
    assert_eq!(next(&mut tap).await["id"], json!("b"));
    settle().await;
    assert!(tap.try_recv().is_err());
    let warnings = logged(Level::WARN);
    assert_eq!(warnings.len(), 3, "{warnings:?}");
    assert!(!everything_logged().contains("yyyy"));
    assert_eq!(fake.state().dials.len(), 1);
    running.stop().await;
}

/// TR-8: at most `max_concurrent_messages` run, what exceeds the queue is dropped, and one warning every 10 seconds
/// counts it.
#[tokio::test(start_paused = true)]
async fn tr8_limits() {
    let fake = Fake::new();
    let server = RedisServer::new(URL)
        .max_concurrent_messages(2)
        // Two waiting messages of 37 bytes on `gated`, each with 256 bytes of overhead.
        .with_queue_bytes(2 * (37 + 5 + 256));
    let running = start::<Service>(&fake, server).await;
    for number in 0..6 {
        // Two wait, the rest does not fit.
        let text = format!(r#"{{"pattern":"gated","data":{number},"id":"{number}"}}"#);
        assert_eq!(text.len(), 37);
        fake.publish("gated", &text);
        settle().await;
    }
    assert_eq!(RUNNING.get(), (2, 2));
    assert!(logged(Level::WARN).is_empty());
    sleep(Duration::from_secs(11)).await;
    assert_eq!(
        logged(Level::WARN),
        ["2 messages from Redis were dropped: more arrived than could be handled"]
    );
    release(6);
    settle().await;
    assert_eq!(RUNNING.get(), (0, 2));
    assert_eq!(take_seen(), ["start 0", "start 1", "start 2", "start 3"]);
    sleep(Duration::from_secs(30)).await;
    assert_eq!(logged(Level::WARN).len(), 1);
    running.stop().await;
}

/// TR-9: an answer above the limit becomes an internal error; one that finds no connection is dropped.
#[tokio::test(start_paused = true)]
async fn tr9_answers_that_cannot_be_sent() {
    let fake = Fake::new();
    let running = start::<Service>(&fake, RedisServer::new(URL).max_message_size(200)).await;
    let mut tap = fake.tap("big.reply");
    fake.publish("big", r#"{"pattern":"big","data":500,"id":"a"}"#);
    assert_eq!(
        next(&mut tap).await,
        json!({"id": "a", "err": {"status": "error", "message": "Internal server error"}, "isDisposed": true})
    );
    assert_eq!(logged(Level::ERROR).len(), 1);
    let mut tap = fake.tap("gated.reply");
    fake.publish("gated", r#"{"pattern":"gated","data":1,"id":"b"}"#);
    settle().await;
    fake.state().refuse = true;
    fake.cut();
    settle().await;
    release(1);
    settle().await;
    assert!(tap.try_recv().is_err());
    assert!(
        logged(Level::WARN)
            .iter()
            .any(|line| line.starts_with("an answer is dropped")),
        "{}",
        everything_logged()
    );
    running.stop().await;
}

/// TR-10: nothing is published before the reply channel is confirmed, calls share the subscription, the id is 16
/// random bytes, and the first packet with it ends the call. The replies are written as NestJS sends them.
#[tokio::test(start_paused = true)]
async fn tr10_reply_channel() {
    let fake = Fake::new();
    let mut tap = fake.tap("sum");
    let client = client(&fake);
    fake.state().hold = true;
    let first = call(&client, "sum", json!(1));
    fake.until(|state| state.count("SUBSCRIBE") == 1).await;
    sleep(Duration::from_secs(1)).await;
    assert_eq!(fake.state().count("PUBLISH"), 0);
    fake.release();
    let id = next(&mut tap).await["id"].as_str().unwrap().to_owned();
    assert_eq!(id.len(), 32);
    assert!(id.chars().all(|c| c.is_ascii_hexdigit()));
    fake.publish("sum.reply", r#"{"id":"someone else","response":0}"#);
    fake.publish("sum.reply", &format!(r#"{{"id":"{id}","response":1}}"#));
    fake.publish(
        "sum.reply",
        &format!(r#"{{"id":"{id}","isDisposed":true}}"#),
    );
    assert_eq!(first.await.unwrap().unwrap(), json!(1));

    let second = call(&client, "sum", json!(2));
    let third = call(&client, "sum", json!(3));
    let ids = [next(&mut tap).await, next(&mut tap).await];
    assert_ne!(ids[0]["id"], ids[1]["id"]);
    for packet in &ids {
        let id = packet["id"].as_str().unwrap();
        let data = packet["data"].as_i64().unwrap();
        let reply = if data == 2 {
            format!(r#"{{"id":"{id}","isDisposed":true}}"#)
        } else {
            format!(r#"{{"id":"{id}","err":"boom","status":"error"}}"#)
        };
        fake.publish("sum.reply", &reply);
    }
    assert_eq!(second.await.unwrap().unwrap(), Value::Null);
    assert!(matches!(third.await.unwrap(), Err(ClientError::Remote(_))));
    assert_eq!(fake.state().count("SUBSCRIBE"), 1);
    assert!(logged(Level::WARN).is_empty());
}

/// TR-10: the subscription ends 30 seconds after the last call, and not before.
#[tokio::test(start_paused = true)]
async fn tr10_subscription_expires() {
    let fake = Fake::new();
    let running = serve(&fake).await;
    let client = client(&fake);
    call(&client, "sum", json!([1])).await.unwrap().unwrap();
    sleep(Duration::from_secs(20)).await;
    call(&client, "sum", json!([1])).await.unwrap().unwrap();
    sleep(Duration::from_secs(29)).await;
    assert_eq!(fake.state().subscribers("sum.reply"), 1);
    sleep(Duration::from_secs(2)).await;
    assert_eq!(fake.state().subscribers("sum.reply"), 0);
    let subscribes = fake.state().count("SUBSCRIBE");
    call(&client, "sum", json!([1])).await.unwrap().unwrap();
    assert_eq!(fake.state().count("SUBSCRIBE"), subscribes + 1);
    running.stop().await;
}

/// TR-11: a request nobody listens for fails at once; an event succeeds.
#[tokio::test(start_paused = true)]
async fn tr11_no_receiver() {
    let fake = Fake::new();
    let client = client(&fake);
    let before = Instant::now();
    let failed = client.send(Pattern::from("sum"), Value::Null).await;
    match failed {
        Err(ClientError::Connect(error)) => {
            assert_eq!(error.to_string(), "no service listens on `sum`");
        }
        other => panic!("{other:?}"),
    }
    assert!(before.elapsed() < Duration::from_secs(1));
    client
        .emit(Pattern::from("sum"), Value::Null)
        .await
        .unwrap();
    assert!(
        logged(Level::DEBUG)
            .iter()
            .any(|line| line.starts_with("no service listens on `sum`"))
    );
    assert_eq!(client.pending_len(), 0);
}

/// TR-12: there is no time limit of its own; a call that is given up forgets its id and ignores a late answer.
#[tokio::test(start_paused = true)]
async fn tr12_timeouts_and_late_answers() {
    let fake = Fake::new();
    let mut tap = fake.tap("sum");
    let patient = client(&fake);
    let waiting = call(&patient, "sum", Value::Null);
    next(&mut tap).await;
    sleep(Duration::from_secs(3600)).await;
    assert!(!waiting.is_finished());
    assert_eq!(patient.pending_len(), 1);
    waiting.abort();
    let _ = waiting.await;
    assert_eq!(patient.pending_len(), 0);

    let proxy: ClientProxy<()> =
        ClientProxy::new(RedisClient::new(URL).with_dialer(fake.dialer(URL)))
            .with_timeout(Duration::from_secs(5));
    let late = proxy.send::<Value>("sum", 1).await;
    assert!(matches!(late, Err(ClientError::TimedOut)), "{late:?}");
    let id = next(&mut tap).await["id"].as_str().unwrap().to_owned();
    fake.publish("sum.reply", &format!(r#"{{"id":"{id}","response":1}}"#));
    settle().await;
    assert!(logged(Level::WARN).is_empty());
}

/// TR-13: a lost connection fails every pending call with `Closed` at once, nothing is repeated, and the next call
/// connects.
#[tokio::test(start_paused = true)]
async fn tr13_lost_connection() {
    let fake = Fake::new();
    let running = serve(&fake).await;
    let client = client(&fake);
    let calls: Vec<_> = (0..50).map(|n| call(&client, "gated", json!(n))).collect();
    wait_until(|| RUNNING.get().0 == 50).await;
    let published = fake.state().count("PUBLISH");
    let before = Instant::now();
    fake.cut();
    for pending in calls {
        assert!(matches!(pending.await.unwrap(), Err(ClientError::Closed)));
    }
    assert!(before.elapsed() < Duration::from_secs(1));
    assert_eq!(fake.state().count("PUBLISH"), published);
    release(50);
    wait_until(|| listening_lines() == 1 && fake.state().subscribers("sum") == 1).await;
    assert_eq!(call(&client, "sum", json!([4])).await.unwrap().unwrap(), 4);
    running.stop().await;
}

/// TR-13, CL4: a connection that was lost while idle is replaced by the next call, which succeeds.
#[tokio::test(start_paused = true)]
async fn tr13_idle_loss() {
    let fake = Fake::new();
    let running = serve(&fake).await;
    let client = client(&fake);
    call(&client, "sum", json!([1])).await.unwrap().unwrap();
    fake.cut();
    wait_until(|| fake.state().subscribers("sum") == 1).await;
    assert_eq!(call(&client, "sum", json!([2])).await.unwrap().unwrap(), 2);
    running.stop().await;
}

/// TR-14: the server connects again, waiting twice as long each time up to 10 seconds, and subscribes to
/// everything again.
#[tokio::test(start_paused = true)]
async fn tr14_reconnect() {
    let fake = Fake::new();
    let running = serve(&fake).await;
    fake.state().refuse = true;
    let lost = Instant::now();
    fake.cut();
    fake.until(|state| state.dials.len() == 12).await;
    let dials = fake.state().dials.clone();
    let mut previous = lost;
    let mut delay = Duration::from_millis(100);
    for &dial in &dials[1..] {
        let waited = dial - previous;
        assert!(
            waited >= delay / 2 && waited <= delay + Duration::from_millis(5),
            "{waited:?} of {delay:?}"
        );
        previous = dial;
        delay = (delay * 2).min(Duration::from_secs(10));
    }
    fake.state().refuse = false;
    wait_until(|| fake.state().subscribers("seen") == 1).await;
    assert_eq!(fake.state().subscribers("sum"), 1);
    fake.publish("seen", r#"{"data":"again"}"#);
    settle().await;
    assert_eq!(take_seen(), [r#"seen "again""#]);
    running.stop().await;
}

/// TR-14, TR-X3: a first connection that fails ends the start with `AppError::Listen`.
#[tokio::test(start_paused = true)]
async fn tr14_first_connection_must_succeed() {
    /// Makes the fake refuse, and what the error then says.
    type Case = (fn(&Fake), &'static str);
    let cases: [Case; 3] = [
        (|fake| fake.state().refuse = true, "connection refused"),
        (|fake| fake.state().old = true, "needs Redis 6 or later"),
        (
            |fake| fake.state().password = Some("other".to_owned()),
            "the server refused the credentials",
        ),
    ];
    for (break_it, cause) in cases {
        capture();
        let fake = Fake::new();
        break_it(&fake);
        let url = "redis://user:hunter2@fake:7000";
        let server = RedisServer::new(url).with_dialer(fake.dialer(url));
        let service = create_microservice::<Service>(server).await.unwrap();
        let error = service.listen().await.unwrap_err();
        assert!(matches!(error, AppError::Listen { .. }), "{error:?}");
        assert_eq!(
            error.to_string(),
            format!("cannot listen on redis://fake:7000: {cause}")
        );
        assert!(!format!("{error:?}").contains("hunter2"));
        let client = RedisClient::new(url).with_dialer(fake.dialer(url));
        match client.connect().await {
            Err(ClientError::Connect(error)) => assert_eq!(error.to_string(), cause),
            other => panic!("{other:?}"),
        }
        assert_eq!(fake.state().dials.len(), 2);
    }
    assert!(!everything_logged().contains("hunter2"));
}

/// TR-15: a connection that goes silent is noticed by the ping, for a server and for a waiting call.
#[tokio::test(start_paused = true)]
async fn tr15_silent_connection() {
    let fake = Fake::new();
    let running = serve(&fake).await;
    let client = client(&fake);
    let pending = call(&client, "gated", json!(1));
    wait_until(|| RUNNING.get().0 == 1).await;
    let before = Instant::now();
    fake.silence();
    assert!(matches!(pending.await.unwrap(), Err(ClientError::Closed)));
    assert!(before.elapsed() <= Duration::from_secs(21));
    wait_until(|| fake.state().subscribers("sum") == 1).await;
    assert!(before.elapsed() <= Duration::from_secs(22));
    assert_eq!(call(&client, "sum", json!([1])).await.unwrap().unwrap(), 1);
    release(1);
    running.stop().await;
}

/// TR-15: a command without an answer for 5 seconds counts as a lost connection.
#[tokio::test(start_paused = true)]
async fn tr15_unanswered_command() {
    let fake = Fake::new();
    let client = client(&fake);
    client.connect().await.unwrap();
    fake.silence();
    let before = Instant::now();
    let failed = client.emit(Pattern::from("seen"), Value::Null).await;
    assert!(matches!(failed, Err(ClientError::Closed)), "{failed:?}");
    assert_eq!(before.elapsed(), Duration::from_secs(5));
    client
        .emit(Pattern::from("seen"), Value::Null)
        .await
        .unwrap();
    assert_eq!(fake.state().dials.len(), 2);
}

/// TR-16: on shutdown the server unsubscribes, drops what has not started, and waits for what runs and sends its
/// answer.
#[tokio::test(start_paused = true)]
async fn tr16_shutdown_while_requests_run() {
    let fake = Fake::new();
    let server = RedisServer::new(URL).max_concurrent_messages(1);
    let running = start::<Service>(&fake, server).await;
    let mut tap = fake.tap("gated.reply");
    fake.publish("gated", r#"{"pattern":"gated","data":1,"id":"a"}"#);
    fake.publish("gated", r#"{"pattern":"gated","data":2,"id":"b"}"#);
    wait_until(|| RUNNING.get().0 == 1).await;
    running.handle.shutdown();
    wait_until(|| fake.state().subscribers("gated") == 0).await;
    settle().await;
    assert!(!running.task.is_finished());
    release(2);
    assert_eq!(next(&mut tap).await["id"], json!("a"));
    running.task.await.unwrap().unwrap();
    assert_eq!(take_seen(), ["start 1"]);
    assert!(tap.try_recv().is_err());
    wait_until(|| fake.state().connections() == 0).await;
}

/// TR-16, CL6: `close` fails pending calls and abandons an attempt to connect; a later call connects again.
#[tokio::test(start_paused = true)]
async fn tr16_close_of_a_client() {
    let fake = Fake::new();
    let mut tap = fake.tap("sum");
    let client = client(&fake);
    let pending = call(&client, "sum", Value::Null);
    next(&mut tap).await;
    client.close().await;
    assert!(matches!(pending.await.unwrap(), Err(ClientError::Closed)));
    fake.until(|state| state.connections() == 0).await;
    assert_eq!(fake.state().dials.len(), 1);

    fake.state().hang = true;
    let waiting = call(&client, "sum", Value::Null);
    fake.until(|state| state.dials.len() == 2).await;
    client.close().await;
    assert!(matches!(waiting.await.unwrap(), Err(ClientError::Closed)));
    fake.state().hang = false;
    client.connect().await.unwrap();
    assert_eq!(fake.state().connections(), 1);
}

/// A client encodes before it connects: a request above the limit opens nothing.
#[tokio::test(start_paused = true)]
async fn requests_above_the_limit_are_not_sent() {
    let fake = Fake::new();
    let client = RedisClient::new(URL)
        .max_message_size(10)
        .with_dialer(fake.dialer(URL));
    let sent = client.send(Pattern::from("sum"), Value::Null).await;
    assert!(matches!(sent, Err(ClientError::Encode(_))), "{sent:?}");
    let emitted = client.emit(Pattern::from("sum"), Value::Null).await;
    assert!(matches!(emitted, Err(ClientError::Encode(_))));
    assert!(fake.state().dials.is_empty());
}

/// TR-17, SEC-1, SEC-2: the address shows no credentials, and a password that crosses a network gives one warning.
#[tokio::test(start_paused = true)]
async fn tr17_sec_address_and_warnings() {
    capture();
    let fake = Fake::new();
    let url = "redis://admin:hunter2@cache:6380";
    let server = RedisServer::new(url);
    assert_eq!(
        pravel::Transport::address(&server).unwrap(),
        "redis://cache:6380"
    );
    let service = create_microservice::<Service>(server.with_dialer(fake.dialer(url)))
        .await
        .unwrap();
    let handle = service.shutdown_handle();
    let task = tokio::spawn(service.listen());
    wait_until(|| listening_lines() == 1).await;
    assert!(
        logged(Level::INFO).contains(&"microservice listening on redis://cache:6380".to_owned())
    );
    let warning = "the password for redis://cache:6380 is sent unencrypted. Use `rediss://` unless the network is private";
    assert_eq!(logged(Level::WARN), [warning]);
    let client = RedisClient::new(url).with_dialer(fake.dialer(url));
    client.connect().await.unwrap();
    client.close().await;
    client.connect().await.unwrap();
    assert_eq!(logged(Level::WARN), [warning, warning]);
    let local = "redis://:hunter2@127.0.0.1";
    RedisClient::new(local)
        .with_dialer(fake.dialer(local))
        .connect()
        .await
        .unwrap();
    assert_eq!(logged(Level::WARN).len(), 2);
    handle.shutdown();
    task.await.unwrap().unwrap();
    assert!(!everything_logged().contains("hunter2"));
}

/// TR-X1, TR-X2, SEC-2: a URL that cannot be used fails at the start, and its text is in no error.
#[tokio::test(start_paused = true)]
async fn trx_unusable_urls() {
    let invalid = "the Redis URL is not valid: it looks like `redis://user:password@host:6379`";
    let mut cases = vec![("http://:hunter2@cache", "Redis", invalid)];
    if !cfg!(feature = "tls") {
        cases.push((
            "rediss://:hunter2@cache",
            "rediss://cache:6379",
            "`rediss://` needs the feature `tls` of pravel-transport-redis",
        ));
    }
    for (url, address, cause) in cases {
        let service = create_microservice::<Service>(RedisServer::new(url))
            .await
            .unwrap();
        let error = service.listen().await.unwrap_err();
        assert_eq!(
            error.to_string(),
            format!("cannot listen on {address}: {cause}")
        );
        assert!(!format!("{error:?}").contains("hunter2"));
        match RedisClient::new(url).connect().await {
            Err(error @ ClientError::Connect(_)) => {
                assert_eq!(
                    error.to_string(),
                    format!("the service cannot be reached: {cause}")
                );
            }
            other => panic!("{other:?}"),
        }
    }
}

/// The real way to connect, over TCP: signing in with a password, a round trip, and a port nobody listens on.
/// Time runs here, because the input and output are those of the system.
#[tokio::test]
async fn real_connections_over_tcp() {
    capture();
    let fake = Fake::new();
    fake.state().password = Some("p@ss".to_owned());
    let port = fake.listen().await;
    let url = format!("redis://user:p%40ss@127.0.0.1:{port}/3");
    let service = create_microservice::<Service>(RedisServer::new(url.clone()))
        .await
        .unwrap();
    let handle = service.shutdown_handle();
    let task = tokio::spawn(service.listen());
    fake.until(|state| state.subscribers("sum") == 1).await;
    let client = RedisClient::new(url);
    let sum = client.send(Pattern::from("sum"), json!([2, 2])).await;
    assert_eq!(sum.unwrap(), json!(4));
    client.close().await;
    handle.shutdown();
    task.await.unwrap().unwrap();
    let refused = RedisClient::new("redis://127.0.0.1:1").connect().await;
    match refused {
        Err(ClientError::Connect(error)) => assert_eq!(error.to_string(), "connection refused"),
        other => panic!("{other:?}"),
    }
}

/// TR-X2: with the feature `tls` a `rediss://` URL starts a handshake, which fails as an error against a server
/// that closes, and does not panic for want of a provider of cryptography.
#[cfg(feature = "tls")]
#[tokio::test]
async fn rediss_has_a_provider_of_cryptography() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    tokio::spawn(async move { while listener.accept().await.is_ok() {} });
    let failed = RedisClient::new(format!("rediss://127.0.0.1:{port}"))
        .connect()
        .await;
    assert!(matches!(failed, Err(ClientError::Connect(_))), "{failed:?}");
}

/// Returns the URL of the real server of the ignored tests.
fn real_url() -> String {
    std::env::var("REDIS_URL").expect("set REDIS_URL")
}

/// Starts `Service` on the real server, on channels that other tests do not use at the same time.
async fn real_service() -> Running {
    capture();
    let service = create_microservice::<Service>(RedisServer::new(real_url()))
        .await
        .unwrap();
    let handle = service.shutdown_handle();
    let task = tokio::spawn(service.listen());
    wait_for_real(|| listening_lines() == 1).await;
    Running { handle, task }
}

/// Waits in real time until `done`, 30 seconds at most.
async fn wait_for_real(done: impl Fn() -> bool) {
    timeout(Duration::from_secs(30), async {
        while !done() {
            sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .unwrap();
}

/// A round trip over a real Redis, and over `rediss://` when `REDIS_URL` says so and the feature `tls` is on.
#[tokio::test]
#[ignore = "needs a Redis server in REDIS_URL; run with --test-threads=1"]
async fn real_redis_round_trip() {
    let running = real_service().await;
    let client = RedisClient::new(real_url());
    let sum = client.send(Pattern::from("sum"), json!([1, 2])).await;
    assert_eq!(sum.unwrap(), json!(3));
    client.close().await;
    running.stop().await;
}

/// Server and client connect again after their connections are killed (`CLIENT KILL`).
#[tokio::test]
#[ignore = "needs a Redis server in REDIS_URL that may lose all its Pub/Sub connections"]
async fn real_redis_killed_connections() {
    let running = real_service().await;
    let client = RedisClient::new(real_url());
    client.send(Pattern::from("sum"), json!([1])).await.unwrap();
    let mut admin = redis::Client::open(real_url())
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap();
    let _: redis::Value = redis::cmd("CLIENT")
        .arg("KILL")
        .arg("TYPE")
        .arg("pubsub")
        .query_async(&mut admin)
        .await
        .unwrap();
    wait_for_real(|| {
        logged(Level::INFO)
            .iter()
            .any(|line| line.ends_with("again"))
    })
    .await;
    let sum = client.send(Pattern::from("sum"), json!([2])).await;
    assert_eq!(sum.unwrap(), json!(2));
    client.close().await;
    running.stop().await;
}
