---
name: pravel-transport-redis
description: "Redis Pub/Sub microservices for Pravel (Rust), Transport.REDIS of @nestjs/microservices. Use for message patterns, events, ClientProxy or talking to NestJS services over Redis."
---

# pravel-transport-redis

## Install

```toml
pravel = { git = "https://github.com/praveldev/pravel", features = ["microservices"] }
pravel-transport-redis = { git = "https://github.com/praveldev/transport-redis" }
```

Or `pravel add pravel-transport-redis`; then enable the feature `microservices` of `pravel` yourself.

| Feature | Adds |
|---|---|
| `tls` | `rediss://` URLs |

## Minimal example

```rust,no_run
use std::time::Duration;

use pravel::{ClientProxy, prelude::*};
use pravel_transport_redis::{RedisClient, RedisContext, RedisServer};

/// Handles messages.
#[controller]
impl MathController {
    /// Adds the numbers.
    #[message_pattern("sum")]
    pub async fn sum(#[payload] numbers: Vec<i64>) -> i64 {
        numbers.iter().sum()
    }

    /// Takes the channel.
    #[event_pattern("orders")]
    pub async fn order(#[ctx] context: RedisContext) {
        let _ = context.get_channel();
    }
}

/// The application.
#[module(controllers = [MathController])]
pub struct AppModule;

/// Names the other service.
pub enum Math {}

/// Creates the service and a client, then serves.
#[pravel::main]
async fn main() -> Result<(), AppError> {
    let service = Factory::create_microservice::<AppModule>(RedisServer::new("redis://redis:6379")).await?;
    let client: ClientProxy<Math> =
        ClientProxy::new(RedisClient::new("redis://redis:6379")).with_timeout(Duration::from_secs(5));
    let _ = client;
    service.listen().await
}
```

## Common tasks

| Task | Code |
|---|---|
| Serve next to HTTP | `app.connect_microservice(RedisServer::new(url))`, then `app.listen(3000)` |
| Apply the global guards, pipes, filters too | `pravel::MicroserviceOptions::new(server).inherit_app_config(true)` |
| Provide a client | `providers = [{ provide: ClientProxy<Math>, use_value: ClientProxy::new(RedisClient::new(url)) }]` |
| Inject it | `fn constructor(math: ClientProxy<Math>);` |
| Request | `self.math.send::<i64>("sum", vec![1, 2, 3]).await?` |
| Event | `self.math.emit("orders", order).await?` |
| Fail a request on purpose | `return Err(RpcException::new("no stock").into());` |
| Read the channel | `context.get_channel()` |
| Patterns as globs (`orders.*`) | `RedisServer::new(url).wildcards(true)` |
| Message size (default 16 MiB) | `.max_message_size(bytes)` on server and client |
| Handlers at a time (default 1000) | `RedisServer` `.max_concurrent_messages(n)` |
| Sign in | `redis://user:password@host:6379` |

## Rules that are easy to get wrong

- Use `rediss://` (feature `tls`) across a network that is not private: with `redis://` the password is sent unencrypted.
- Anyone who can publish on your Redis can call your handlers: protect the server with a password and a private network.
- Redis ignores the database number for Pub/Sub, so environments that share a server need different patterns.
- Delivery is at most once: a message sent while nobody listens, or during a reconnect, is lost. For work that must not be lost use `pravel-queue`.
- Every instance of a service receives every message. There are no queue groups: to share work use NATS with a queue group, or `pravel-queue`.
- A request has no time limit unless the client has `with_timeout`.
- Patterns are literal unless `wildcards(true)`. A glob with event handlers only never answers a request.
- A URL that cannot be used fails at `listen` on the server and at the first call of the client.
- `send` fails when no service listens; a request is never repeated.
- `emit` must be awaited.

## Testing

Test handlers without a server, with `pravel-testing` (`features = ["microservices"]`, in `[dev-dependencies]`):

```text
let service = Test::create_testing_module::<AppModule>().compile().await?.start_microservice().await?;
let client: ClientProxy<Math> = service.client();
assert_eq!(client.send::<i64>("sum", vec![1, 2, 3]).await?, 6);
service.close().await?;
```

This runs in process and passes a `TcpContext`, so a handler that takes `RedisContext` or relies on wildcards needs a test against a real Redis.

## Do not

| NestJS habit | Write instead |
|---|---|
| `options: { host, port, password }` | One URL: `RedisServer::new("redis://:password@host:6379")` |
| `ClientsModule.register` with a token | `ClientProxy<Math>` with an empty `enum Math {}` as the name |
| `client.send(..).subscribe()` or `firstValueFrom` | `.await` the call |
| `throw new RpcException(..)` | `return Err(RpcException::new(..).into())` |
| `@Payload()`, `@Ctx()` | `#[payload]`, `#[ctx]` |
| Serializers, record builders, `retryAttempts` | Not there; reconnection is automatic |

Not supported: Redis Cluster, Sentinel, and TLS with client certificates.
