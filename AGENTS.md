# Instructions for AI assistants

**You write an application that uses `pravel-transport-redis`:** read [skills/pravel-transport-redis/SKILL.md](skills/pravel-transport-redis/SKILL.md). The framework itself has [a skill of its own](https://github.com/praveldev/pravel/blob/main/skills/pravel/SKILL.md): read it too when you have not used pravel before. To make a skill available in your own project, copy its folder to `.claude/skills/`, or to the place where your tool looks for skills.

**You change this repository:** read [CONTRIBUTING.md](CONTRIBUTING.md) first. In short:

- A change is done when these pass: `cargo fmt --all --check`, `cargo clippy --workspace --all-targets --all-features -- -D warnings`, `cargo test --workspace --all-features`.
- No `unwrap`, `expect`, `panic!`, `todo!`, indexing or `unsafe` outside tests. The lints refuse them.
- Everything is in English, and every function has a `///` comment that says what it does and when it fails.
- No secret in an error, a log or `Debug` output.
- When you change what users write, change the skill and the README too: their Rust blocks run as tests.
