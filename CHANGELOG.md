# Changelog

## 0.3.0 (2026-12-29)

Install this GitHub-only release from [tag v0.3.0](https://github.com/f1b0-gh/antalya-rs/tree/v0.3.0).

- **Breaking change.** Every `CommandReport` now carries a `RecoveryReceipt`.
  Direct commands verify the principal before dispatch. See the
  [migration notes](docs/compatibility.md#changes-since-02) for callers
  constructing reports or counting control requests.
- A host that independently rules out further execution can
  [recover a quarantined slot](docs/client.md#admitted-arrow-decoding)
  without a query-log record. An unknown effect stays unknown.
- Both [export formats](docs/client.md#validated-ipc-exports) budget for compressed
  responses even when requesting plain IPC. Files also reserve the footer.
- Fixed two panics on malformed IPC data. The shared validator rejects unknown
  field types and partial elements in typed buffers before Arrow decodes them.
- Added deterministic mutation tests and a [libFuzzer target](docs/testing.md#fuzzing-ipc-exports)
  for full export validation. CI checks the shared LZ4 dependency and runs
  the RustSec audit weekly.

## 0.2.0 (2026-12-29)

Install this GitHub-only release from [tag v0.2.0](https://github.com/f1b0-gh/antalya-rs/tree/v0.2.0).

### Breaking changes

See the [migration guide](docs/compatibility.md) for examples.

- `execute_command` now returns `CommandError` on failure, cancellation or
  missing proof. Attempted commands retain their reports, including dispatch
  timeout metrics. Use `execute_command_report` to handle all outcomes directly.
- `Endpoint::parse` requires HTTPS. TLS is enabled by default. Isolated HTTP
  fixtures must opt in with `Endpoint::parse_insecure_http`.
- `ResourceLimits`, `ExecutionLimits`, `PoolOptions`, `TerminalPolicy` and
  `ExportOptions` are non-exhaustive. Replace struct literals with `default()`
  and chainable setters.

### Other changes

- Updated the locked `serde_json` and `url` versions to 1.0.157 and 2.5.9
  and added a RustSec audit to CI. Applications resolve their own versions.
  Check existing lockfiles for both packages and upgrade older resolutions.
- Discarding a command report produces a warning. Use `ensure_success()` on
  reports from prepared commands or `execute_command_report`.
- CI tracks Arrow's [mandatory chrono dependency](docs/testing.md#tracking-the-chrono-warning)
  weekly. RustSec's maintenance warning remains visible.
- `Query::max_execution_time(seconds)` requests a server time limit with
  exceptions on timeout. `Endpoint::parse_https` rejects cleartext URLs.
- A saved receipt and a matching terminal observation can now release a dropped
  [quarantined slot](docs/client.md#admitted-arrow-decoding) exactly once.
- `Execution::server_exception_code` exposes numeric response codes, including
  late framed exceptions, without retaining server messages.
- [IPC exports](docs/client.md#validated-ipc-exports) request uncompressed Arrow
  by default and honor the configured Zstd option. Validation now checks
  metadata, layouts, dictionaries and compression bounds before decoding.
  A server that previously compressed by default may send larger files.
  Exports can now reject files with unsupported layouts or excessive metadata.
  The effective default file limit remains 512 MiB. Applications using a path
  dependency may need to refresh their lockfile to record the direct
  `lz4_flex` dependency.

## 0.1.1

This release added opt-in Zstd decoding for high-level Arrow queries.
The [crates.io archive](https://crates.io/crates/antalya-rs/0.1.1) matches
[source tag v0.1.1](https://github.com/f1b0-gh/antalya-rs/tree/v0.1.1).
Its [SHA-256 checksum](https://crates.io/api/v1/crates/antalya-rs/0.1.1) is
`7e62072e6ded6a106097979df75e37d70f02ab61d2b4a45db5afdf0421e24ebd`.
