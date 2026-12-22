![Pravel Redis: messages between services over Redis Pub/Sub](assets/banner.png)

# Pravel Transport for Redis

[![CI](https://github.com/praveldev/transport-redis/actions/workflows/ci.yml/badge.svg)](https://github.com/praveldev/transport-redis/actions/workflows/ci.yml)
[![License: MIT OR Apache-2.0](https://img.shields.io/badge/license-MIT%20OR%20Apache--2.0-blue.svg)](#license)
[![Rust 1.100+](https://img.shields.io/badge/rust-1.100%2B-orange.svg)](Cargo.toml)

> **Status: in development and not ready for production.** `pravel-transport-redis` is an extension of [Pravel](https://github.com/praveldev/pravel), a Rust framework with the structure of NestJS. It is not on crates.io, and its API may change before 1.0.

`pravel-transport-redis` is `Transport.REDIS` of NestJS. Handlers, `ClientProxy` and patterns are those of the microservices of pravel, which use TCP by default. It was run with NestJS 12.7.4 services in both directions, over Redis 8: requests, errors, events and patterns that are objects. The Rust blocks on this page are doctests that compile and do not connect.

```toml
pravel = { git = "https://github.com/praveldev/pravel", features = ["microservices"] }
pravel-transport-redis = { git = "https://github.com/praveldev/transport-redis" }
```

## A service

NestJS:

```ts
const app = await NestFactory.createMicroservice(AppModule, {
  transport: Transport.REDIS, options: { host: 'redis', port: 6379 },
});
```

pravel:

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

/// Creates the service, and a client that calls another one.
#[pravel::main]
async fn main() -> Result<(), AppError> {
    let _service = Factory::create_microservice::<AppModule>(RedisServer::new("redis://redis:6379")).await?;
    let client: ClientProxy<Math> =
        ClientProxy::new(RedisClient::new("redis://redis:6379")).with_timeout(Duration::from_secs(5));
    let _ = client;
    Ok(())
}
```

Without macros, the handlers are declared in `configure` with `message_pattern` and `event_pattern`. The transport is a plain value:

```rust,no_run
use pravel_transport_redis::RedisServer;

/// Builds the values that the factory takes.
fn main() {
    let _redis = RedisServer::new("rediss://user:password@redis:6380").wildcards(true);
}
```

## Options

- The URL is `redis://user:password@host:6379`, or `rediss://` with the feature `tls`.
- `wildcards(true)` makes the patterns globs.
- `max_message_size(..)` is 16 MiB and `max_concurrent_messages(..)` 1000 unless you set them.
- `RedisContext::get_channel` gives the channel of a message.

## Delivery

Messages are delivered **at most once**: a message sent while nobody listens, or during a reconnect, is lost. Every instance of a service receives every message. Redis ignores the database number for Pub/Sub, so environments that share a server need different patterns. For work that must not be lost, use a [queue](https://github.com/praveldev/queue).

With `wildcards(true)`, a pattern that has event handlers only never answers a request. So a service that only listens cannot disturb the one that answers.

## Differences from NestJS

- The connection is a URL, not `host` and `port`.
- There are no serializers, deserializers, record builders or `retryAttempts`: a lost connection is made again by itself.

## Not supported yet

Redis Cluster and Sentinel, and TLS with client certificates.

## For AI assistants

[skills/pravel-transport-redis](skills/pravel-transport-redis/SKILL.md) is an agent skill: one file with what an assistant needs to use this crate. Copy the folder to `.claude/skills/` of your project, or to the place where your tool looks for skills. Its Rust blocks run as tests. [AGENTS.md](AGENTS.md) is for assistants that work on this repository.

## Contributing

Issues and pull requests are welcome: see [CONTRIBUTING.md](CONTRIBUTING.md) and the [code of conduct](CODE_OF_CONDUCT.md). Report a vulnerability in private, as [SECURITY.md](SECURITY.md) describes. What changed is in the [changelog](CHANGELOG.md).

## License

Licensed under either of [Apache License, Version 2.0](LICENSE-APACHE) or [MIT license](LICENSE-MIT) at your option.

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in `pravel-transport-redis` by you, as defined in the Apache-2.0 license, shall be dual licensed as above, without any additional terms or conditions.
