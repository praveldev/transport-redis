//! Messages over Redis Pub/Sub for pravel, compatible with `Transport.REDIS` of NestJS.
//!
//! [`RedisServer`] is a [`Transport`](pravel::Transport) and [`RedisClient`] a
//! [`ClientTransport`](pravel::ClientTransport). Handlers are declared as for every other transport, with
//! `message_pattern` and `event_pattern` or their attributes.
//!
//! ```no_run
//! use std::{sync::Arc, time::Duration};
//!
//! use pravel::{ClientProxy, Module, ModuleBuilder, create_microservice};
//! use pravel_transport_redis::{RedisClient, RedisServer};
//!
//! /// The module of the service.
//! struct AppModule;
//!
//! impl Module for AppModule {
//!     type Imports = ();
//!
//!     /// Creates the module.
//!     async fn create((): ()) -> pravel::Result<Self> {
//!         Ok(Self)
//!     }
//!
//!     /// Declares nothing.
//!     fn configure(self: &Arc<Self>, _module: &mut ModuleBuilder) {}
//! }
//!
//! /// Names the other service.
//! enum Math {}
//!
//! # /// Serves, and makes a client of another service.
//! # async fn run() -> Result<(), Box<dyn std::error::Error>> {
//! let client: ClientProxy<Math> =
//!     ClientProxy::new(RedisClient::new("redis://redis:6379")).with_timeout(Duration::from_secs(5));
//! create_microservice::<AppModule>(RedisServer::new("redis://redis:6379"))
//!     .await?
//!     .listen()
//!     .await?;
//! # Ok(())
//! # }
//! ```
//!
//! # Delivery
//!
//! Redis Pub/Sub delivers **at most once**: a message published while nobody is subscribed, or during a reconnect,
//! is lost, and every instance of a service receives every message. Use `pravel-queue` when work must not be lost or
//! must be shared.
//!
//! The channel of a pattern is its route, without a prefix, because NestJS expects the bare pattern. Pub/Sub ignores
//! the database number, so environments that share a server need different patterns.
//!
//! **Status:** new. Tested with Redis 8 and with NestJS 12.7.4 on the other side, in both directions
//! (`benches/nestjs/interop.mjs`).

mod address;
mod client;
mod connection;
mod context;
#[cfg(test)]
mod fake;
mod server;
#[cfg(test)]
mod tests;

pub use client::RedisClient;
pub use context::RedisContext;
pub use server::RedisServer;

/// Compiles the Rust blocks of the README as doctests.
#[cfg(doctest)]
#[doc = include_str!("../README.md")]
pub struct ReadmeDoctests;

/// Compiles the Rust blocks of the agent skill as doctests.
#[cfg(doctest)]
#[doc = include_str!("../skills/pravel-transport-redis/SKILL.md")]
pub struct SkillDoctests;
