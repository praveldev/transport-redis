# Contributing to pravel-transport-redis

Thank you for helping. This page says how to build and test the repository, and what a change needs to be accepted.

## Before you write code

- **A bug**: open an issue with the smallest program that shows it. A pull request with a failing test is even better.
- **A feature**: open an issue first, so that we can agree on its shape.
- **A vulnerability**: do not open an issue. See [SECURITY.md](SECURITY.md).

A problem of the framework itself, such as modules, routing or the order of guards, belongs in [pravel](https://github.com/praveldev/pravel).

## Build and test

You need Rust 1.100 or newer, with `rustfmt` and `clippy`.

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace
cargo test --workspace --all-features
```

The tests that need a real Redis server are ignored by default. Give them one of their own, because they delete data and close connections:

```bash
REDIS_URL=redis://127.0.0.1:6379 cargo test --workspace --all-features -- --ignored --test-threads=1
```

To try a change of the framework together with this crate, point Cargo at your copy of it, without committing that:

```toml
[patch."https://github.com/praveldev/pravel"]
pravel = { path = "../pravel/crates/pravel" }
pravel-testing = { path = "../pravel/crates/testing" }
```

## Rules for the code

1. **The core works without macros.** A macro only writes builder calls that a user could write by hand.
2. **A wrong structure does not build.** A missing provider, a cycle, or a provider that is not exported is a compile error, not an error at startup.
3. **Requests are handled in the order of NestJS**: middleware, guards, interceptors, pipes, handler, interceptors, and exception filters for errors.
4. **No panics outside tests.** `unwrap`, `expect`, `panic!`, `todo!` and indexing are refused by lints, and `unsafe` is forbidden.
5. **Secrets never reach errors, logs or `Debug`.**
6. **Everything is in English**, and every function has a `///` comment that says what it does and when it fails, not only its name again.

## Pull requests

- One subject for each pull request, with a test that fails without the change.
- Add a line to [CHANGELOG.md](CHANGELOG.md) when users can notice the change, and say so when it breaks code that compiled before.
- Write commit messages as an instruction: "Reject a duplicate route", not "Fixed bug".

## License

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in pravel-transport-redis by you, as defined in the Apache-2.0 license, shall be dual licensed as [MIT](LICENSE-MIT) and [Apache-2.0](LICENSE-APACHE), without any additional terms or conditions.
