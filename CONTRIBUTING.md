# Contributing to RustKafka

Thank you for your interest in contributing to **RustKafka**. This guide documents the workspace architecture, engineering standards, and verification gates every pull request must meet.

---

## 1. Workspace Architecture & Dependency Rules

RustKafka is organized as a 14-crate Cargo workspace with a strict directed acyclic dependency graph (DAG). Keep responsibilities cohesive and respect layer boundaries:

| Layer | Crates | Responsibility |
| :--- | :--- | :--- |
| Foundation | `rk-common`, `rk-config` | Shared types, Kafka `ErrorCode`, clock/filesystem helpers, config loading, validation, redaction, hardware profiling |
| Protocol | `rk-protocol-gen`, `rk-protocol` | Schema-driven codegen from official Kafka JSON specs, wire framing, RecordBatch v0/v1/v2, bounded compression |
| Core Engines | `rk-storage`, `rk-metadata`, `rk-raft`, `rk-replication`, `rk-coordinator`, `rk-security` | Segment log & tiered storage, metadata state machine, OpenRaft quorum, ISR/ELR replication, Classic/KIP-848/KIP-932/KIP-1071/EOS coordinators, TLS/SASL/Kerberos/OIDC/ACL/Quotas |
| Broker Runtime | `rk-broker` | Connection loop, 77-API request dispatcher, Purgatory, replication & maintenance tasks |
| Ops & Entrypoints | `rk-admin-http`, `rk-cli`, `rk-server` | Embedded Web UI / Prometheus / probes, native CLI, final `rustkafka` static binary |

Dependency hygiene rules:
- Never introduce circular dependencies or pull heavy runtime crates (e.g., full `tokio` features) into foundational crates like `rk-common`.
- Add new third-party dependencies to `[workspace.dependencies]` in the root `Cargo.toml` only when clearly justified; avoid unused dependencies.
- Keep internal implementation modules `pub(crate)` and re-export only intentional public APIs at the crate root.

---

## 2. Coding & Engineering Standards

### Safety & Correctness
- **Zero `unsafe` code**: `#![forbid(unsafe_code)]` and `unused_must_use = "deny"` are enforced workspace-wide.
- **No panics on untrusted or runtime paths**: Never use `.unwrap()` or `.expect()` in production code paths (network I/O, protocol decoding, storage recovery, authentication, or admin handlers). Propagate `RkResult<T>` explicitly.
- **Fail-fast, never silent fallback**: Reject malformed inputs, invalid enums, truncated payloads, and serialization/persistence failures explicitly. Never swallow errors with `let _ = ...` when correctness, durability, or security is affected.
- **Persist-before-mutate**: For Raft WAL, storage checkpoints, and transaction/offset state, persist durably before advancing in-memory state. Use `rk_common::fs::write_atomic_durable` for atomic durable files.

### Modularity & Single Source of Truth
- **High cohesion, small modules**: Split large modules by domain responsibility (e.g., `dispatcher/admin/{topics,configs,acls,...}.rs`, `log/{write,read,maintenance,...}.rs`). Prefer structs over parameter lists with many arguments.
- **Reuse shared primitives**:
  - Wall-clock timestamps: `rk_common::clock::system_now_ms` / `system_now_secs`
  - Atomic durable file writes: `rk_common::fs::{unique_tmp_path, sync_parent_dir, write_atomic_durable}`
  - Secret redaction: `rk_config::Config::redacted()` (never re-implement manual field redaction in CLI or HTTP handlers)
- **Locking discipline**:
  - Never hold `parking_lot::RwLock` / `Mutex` guards across `.await` points.
  - Beware Rust temporary lifetimes in `match` / `if let` expressions on lock guards (bind `let res = lock.write()...;` in a standalone statement before calling functions that re-acquire the lock).
  - Strictly preserve the monotonic lock order between `leader_states` and partition `log.write()`.

### Security Hygiene
- Implement custom `Debug` redaction for structs containing credentials, keys, tokens, or password hashes.
- Use `strip_prefix("User:")` (never `trim_start_matches("User:")`) when stripping Kafka principal prefixes.
- Enforce ACLs, coordinator ownership (`ensure_is_coordinator`), and bounded memory/frame limits on every request path.

---

## 3. Testing Pyramid

- **Unit tests (`src/**/*.rs`)**: Keep fast, deterministic, dependency-light tests alongside the modules they cover (parsers, validators, state machines, codecs, edge cases).
- **Integration & multi-node tests (`crates/*/tests/*.rs`)**: Place multi-node Raft/ISR, disk persistence, HTTP/CLI end-to-end, and chaos tests in `tests/` integration binaries so they stay isolated, readable, and pass cleanly even under macOS default `ulimit -n 256`.
- Always use `tempfile::tempdir()` for test directories so parallel tests never collide or leak files into `/tmp`.
- Every bug fix should include a targeted regression test that reproduces the defect before the fix.

---

## 4. Mandatory Local Verification Before Opening a PR

Run all three gates locally before pushing:

```bash
# 1. Formatting check (enforced by rustfmt.toml)
cargo fmt --all -- --check

# 2. Strict lint check (0 warnings)
cargo clippy --locked --workspace --all-targets -- -D warnings

# 3. Full workspace unit & integration tests
cargo test --workspace --locked
```

If you modify `website/`, also verify:

```bash
cd website && npm run build
```

If you modify `Cargo.toml` dependencies or versions, update `Cargo.lock` (e.g., `cargo check --workspace`) and verify `--locked` passes before committing.
