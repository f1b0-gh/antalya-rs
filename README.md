# antalya-rs

[![CI](https://github.com/f1b0-gh/antalya-rs/actions/workflows/ci.yml/badge.svg)](https://github.com/f1b0-gh/antalya-rs/actions/workflows/ci.yml)

A database can send the first rows of a report and fail before the query
finishes. Publishing those rows as a complete report could hide missing data.
This Rust client for Altinity Antalya lets an application read results in
batches and check that the server actually finished the query.

By default, the client reads Apache Arrow batches over HTTPS and checks the
server’s query log for the final outcome. The [late failure test](https://github.com/f1b0-gh/antalya-rs/blob/v0.3.0/tests/client_cancellation.rs)
shows a valid stream followed by a failed query. Check the [server requirements](#completion-and-server-requirements)
before choosing a completion strategy.

This unofficial community client combines the official ClickHouse client
and Arrow readers with resource limits and validated IPC exports. Your
application handles authorization and acquires the bearer token. The project
is maintained independently of Altinity.

This guide covers the [0.3.0 GitHub release](https://github.com/f1b0-gh/antalya-rs/releases/tag/v0.3.0).
Use the [v0.3.0 Git tag](https://github.com/f1b0-gh/antalya-rs/tree/v0.3.0)
for this version. The previous [0.1.1 release on crates.io](https://crates.io/crates/antalya-rs/0.1.1)
still accepts plain HTTP through `Endpoint::parse` and can return `Ok(report)`
for failed or unconfirmed commands. On 0.1.1, require HTTPS and check
`report.outcome == Outcome::Succeeded` before relying on a command. The Git
dependency below includes command receipts and the updated IPC checks.

## Getting started

With Rust 1.99.1, add these dependencies to your application. For the example,
replace the endpoint with your HTTPS server and set `ANTALYA_TOKEN` to a bearer
token with the query-log access described below.

```toml
[dependencies]
antalya-rs = { git = "https://github.com/f1b0-gh/antalya-rs.git", tag = "v0.3.0" }
tokio = { version = "1", features = ["macros", "rt-multi-thread"] }
```

The default features enable Arrow queries, execution tracking, IPC exports
and HTTPS with system trust. For the lightweight request builder, use
`default-features = false` and supply your own transport and completion checks.
See the [0.3 migration guide](https://github.com/f1b0-gh/antalya-rs/blob/v0.3.0/docs/compatibility.md)
for command receipts, export budgets and changes since 0.1.1.

```rust,no_run
use antalya_rs::{AntalyaClient, Config, Credentials, Endpoint, Outcome, Query};

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let client = AntalyaClient::new(Config::new(
        Endpoint::parse("https://antalya.example:8443")?,
        Credentials::bearer(&std::env::var("ANTALYA_TOKEN")?)?,
    ))?;

    let query = Query::new("SELECT number FROM numbers(10)", "example-1")?;
    let mut execution = client.fetch_arrow(query).await?;
    while let Some(batch) = execution.next_batch().await? {
        println!("{} provisional rows", batch.num_rows());
    }
    assert_eq!(execution.outcome(), Outcome::Succeeded);
    Ok(())
}
```

The batch counts should total **10 rows**. Each printout is provisional.
Only publish the report once the loop has finished successfully and the
outcome is `Succeeded`. A late failure propagates through `next_batch().await?`.

Run async operations in a Tokio runtime with I/O and timers enabled. Reuse the
client across queries. Clones share connection pools, admission limits and
retained-byte budgets. Configured transports disable redirects, proxy discovery
and automatic request retries. `client.with_bearer(new_token)?` selects a new
bearer for future operations while preserving those shared pools and limits.
Existing executions keep their original credentials. Receiver-aware JWT clients
use `with_jwt_receiver` to preserve their reviewed credential constraints.

## Completion and server requirements

Batches are provisional until completion is confirmed. `next_batch()` checks
completion before returning `None` and reports late failures. HTTP 200, transport
EOF, and a valid Arrow stream alone do not prove query success. Dropping an
execution does not confirm remote cancellation.

The default completion strategy needs permitted query-local logging settings,
`SELECT` access to `system.query_log`, and routing of data and verification
requests to the same server. It attempts `SYSTEM FLUSH LOGS query_log`, then polls
for an execution-specific terminal record. Explicit cancellation needs
`KILL QUERY` permission and terminal confirmation.

| Deployment | Completion choice |
|---|---|
| Permitted logging settings and query-log SELECT access | `FlushFirst` (default); scoped flush reduces visibility delay when permitted |
| Read-only queries with setting changes allowed (`readonly=2`) | `ObserveOnly`; allow for the server's log publication interval (7.5 seconds in the pinned fixtures) |
| Framing-capable server and permitted request settings | `InBand` for high-level Arrow; completion arrives with the response, without a query-log lookup |
| Settings locked by `readonly=1` | Tracked execution is unsupported; the client returns the refusal promptly |

Query-log modes require backend affinity behind a load balancer. `InBand` avoids
that requirement for successful high-level Arrow completion; explicit recovery
and cancellation still use query-log observation.

The default fixture targets `26.6.8.20004.altinityantalya`. The optional `InBand`
strategy uses framed HTTP completion on a separate compatible server fixture;
see the [client guide](https://github.com/f1b0-gh/antalya-rs/blob/v0.3.0/docs/client.md#measured-arrow-transport-and-framed-completion).
Project Dynamic/JSON values explicitly in SQL when an Arrow representation is
needed.

## Tested setup

| Component | Version | Why we keep it fixed |
|---|---|---|
| Rust | **1.99.1** | Our tested compiler and declared minimum; one baseline for builds, tests, Clippy, and documentation. |
| Arrow / ClickHouse crates | **59.3.3 / 0.15.3** | Qualified together for HTTP transport and Arrow IPC decoding. Exact pins preserve the tested combination and keep Rust Arrow types aligned. |

Version **0.3** is qualified only for this setup, including
the server fixtures and feature matrix in [testing](https://github.com/f1b0-gh/antalya-rs/blob/v0.3.0/docs/testing.md).
Consumers exchanging `RecordBatch` values must resolve the same Arrow release.
Dependency upgrades are qualified together through the
[update policy](https://github.com/f1b0-gh/antalya-rs/blob/v0.3.0/docs/testing.md#arrow-compatibility).

## API guide

See the [client guide](https://github.com/f1b0-gh/antalya-rs/blob/v0.3.0/docs/client.md).
To browse the API reference locally, run `cargo doc --locked --all-features --no-deps --open`
from a checkout of the tag.

Start with `AntalyaClient::fetch_arrow` and `Execution::next_batch`, or `export`
for validated Arrow files. For DDL, `execute_command` checks the principal
before dispatch and requires confirmed success. If the result is unknown,
use `client.confirm_termination(&report.receipt).await` to investigate without
repeating the command. Use a prepared command to save the receipt before dispatch.


- [Configuration and queries](https://github.com/f1b0-gh/antalya-rs/blob/v0.3.0/docs/client.md#configuration-and-credentials):
  bearer credentials, database selection, typed parameters, and transport policy.
- [Results and completion](https://github.com/f1b0-gh/antalya-rs/blob/v0.3.0/docs/client.md#results-and-completion):
  provisional batches, terminal strategies, progress, and cancellation.
- [Recovery and prepared execution](https://github.com/f1b0-gh/antalya-rs/blob/v0.3.0/docs/client.md#recovery-and-prepared-execution):
  receipts, explicit admission, and observation without replay.
- [Validated IPC exports](https://github.com/f1b0-gh/antalya-rs/blob/v0.3.0/docs/client.md#validated-ipc-exports):
  Arrow file/stream validation and atomic publication.
- [Resource limits and diagnostics](https://github.com/f1b0-gh/antalya-rs/blob/v0.3.0/docs/client.md#resource-limits-and-diagnostics):
  bounded admission, retained-byte accounting, metrics, and typed errors.
- [Host authorization](https://github.com/f1b0-gh/antalya-rs/blob/v0.3.0/docs/client.md#host-authorization) and
  [SQL helpers](https://github.com/f1b0-gh/antalya-rs/blob/v0.3.0/docs/client.md#sql-helpers): frozen requests and typed DDL builders.

**Defaults admit 16 queries but fund only four simultaneous high-level batch
reads:** each pending read reserves 16 MiB from the shared 64 MiB budget. Retained
output and other byte reservations can lower that further. Tune `max_batch_bytes`
and `max_retained_bytes` together with `max_active_queries`.

Keep `BudgetedBatch` wrappers while retaining their arrays. When retained output
prevents a full reservation fitting, `capacity_wait_timeout` limits the wait to
one second by default. Waiting on other queries' pending reads uses the operation
deadline. Consume and drop batches to keep streaming, or configure enough shared
capacity for a collection plus the next batch. See the guide for accounting scope
and explicit raw-data escape hatches.

## Examples and development

Set `ANTALYA_URL` and `ANTALYA_TOKEN` for your server, then run:

```sh
cargo run --locked --example arrow
cargo run --locked --example ipc -- file result.arrow
```

Both examples require an HTTPS URL. For isolated HTTP fixtures, the API
requires explicit opt-in with `Endpoint::parse_insecure_http`.
See [testing](https://github.com/f1b0-gh/antalya-rs/blob/v0.3.0/docs/testing.md) for the feature matrix, Docker fixtures, and
profiling commands. Generate the local API reference with
`cargo doc --locked --all-features --no-deps`.

Licensed under [Apache-2.0](https://github.com/f1b0-gh/antalya-rs/blob/v0.3.0/LICENSE).

[Rust crate reference](https://github.com/f1b0-gh/antalya-rs/blob/v0.3.0/docs/rust-crates.md)

See [query completion and failure handling](ARCHITECTURE.md).
