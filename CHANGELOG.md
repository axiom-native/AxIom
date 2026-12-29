# Changelog

All notable changes to AxIom are documented here. The format follows
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/); versions follow
[SemVer](https://semver.org/). Compatibility is governed by the frozen contracts in
`AGENTS.md` §2: wire `schema_version` and C `abi_version` evolve independently of the
crate version; error codes are add-only.

## [Unreleased]

## [1.0.2] - 2026-12-29

### Added

- Python host binding (`axiom-native` on PyPI, import `axiom_agent`) over the stable
  C ABI: synchronous `Runtime`/`Session`/`EventStream`, asyncio facades
  (`AsyncRuntime`, `AsyncSession`, `AsyncEventStream`), controlled sessions
  with approval handlers (`ControlledSession` / `AsyncControlledSession`),
  structured log callback, typed wire mirrors, cross-language parity runner,
  CLI examples (`examples/python-cli/`), and platform wheels
  (`win_amd64`, `macosx_11_0_arm64`, `manylinux_2_35_x86_64`).
- Lockstep version tooling: `scripts/version.mjs --check` / `--bump <semver>` keeps
  Cargo, npm, Python, and release tag versions synchronized, and a `version-check` CI
  job rejects drift on every pull request.

### Fixed

- Rust controlled sessions now honor custom `auto_allow` lists and keep registered
  actions denied after wrapper close (`permission_denied`), including direct calls
  through the underlying session.
- Tauri approval policy and approval channels are now scoped per window: one window's
  `auto_allow` list or approval channel never applies to another window's requests, missing
  per-window configuration fails closed, and window cleanup removes only that window's approval
  state (unregistering the shared hook after the last window closes).
- Controlled-session submission and close/cleanup are now atomic across Rust, Node, and Tauri:
  close cancels tracked native turns (including active, queued, and in-flight submissions), Node
  close now cancels native turns, Rust/Node `run()` waiters can no longer register after close or
  lose terminal outcomes, and fast Tauri terminals no longer escape `axiom_run` waiters.
- Python async event streams run polls on a dedicated executor, remain reusable after
  `asyncio.wait_for` timeouts, prune cancellation bookkeeping, and install tool handlers
  before native registration.

## [1.0.0] - 2026-12-25

> First public release. Host hooks phase 1 only (`prompt_source`,
> `on_tool_call` approvals); phase 2 (`before_iteration`,
> `after_iteration`, `tool_provider`) is reserved on the wire and arrives
> additively in a later minor. Live provider smokes were run against
> DeepSeek's OpenAI- and Anthropic-compatible endpoints (no proxy).
> crates.io publication of the Rust crates is deferred by the maintainer;
> the GitHub Release and npm packages are the 1.0.0 distribution.

### Added

- Opt-in live provider smoke tests (env-gated; CI never runs them).
- Dependency advisory gate (`cargo audit` / `cargo deny`) in CI.
- `rust-version = "1.85"` (MSRV) declared across the workspace.
- This changelog.

### Fixed

- README documentation links now point at the v2 schema files
  (`schema/config.v2.json`, `schema/events.v2.json`); the frozen v1 files remain
  packaged for reference.

## [0.1.0] — internal development release (not published; staged locally, tag not published)

First complete feature set; staged and verified locally via
`node scripts/release.mjs --stage` / `--verify`.

### Added

- Runtime: sessions, turns, iterations, bounded lossless event streams with
  backpressure, cancellation (turn and per-invocation), FIFO turn policy.
- Providers: OpenAI-compatible and Anthropic streaming clients, SSE decoder,
  unified retry policy (bounded, pre-delta only).
- Tools: schema-validated registry, Rust and host tools, tool progress events.
- Subagents: `axiom_spawn_subagent` with depth (3) and concurrency (4) limits.
- Extensions: prompt sources, turn hooks, tool providers, custom `SessionStore`,
  provider bridge.
- Host hooks phase 1: `prompt_source`, `on_tool_call` approvals, action registration.
- Context budget: `AgentProfile.context_budget.max_input_tokens` request trimming.
- Multimodal v2: inline base64 image content parts, wire schema v2
  (`schema_version = 2`), frozen v1 schemas retained for reference.
- History size bound: `MAX_HISTORY_BYTES` (32 MiB estimate) on import/restore.
- Bindings: stable C ABI (`abi_version = 1`), C++17 RAII header, Qt6 `AxiomClient`,
  Node/Electron napi binding, Tauri v2 commands.
- Observability: tracing spans, structured log sink, sanitized diagnostics.
- Cross-language contract parity harness (9 scenarios × rust/node/cpp).
- Release engineering: staging/verify/publish scripts, CI matrix
  (Windows/macOS/Linux, C/C++/Qt/Node/Electron/Tauri smokes).

[Unreleased]: https://github.com/axiom-native/AxIom/compare/1.0.2...HEAD
[1.0.2]: https://github.com/axiom-native/AxIom/compare/1.0.0...1.0.2
[1.0.0]: https://github.com/axiom-native/AxIom/compare/0.1.0...1.0.0
