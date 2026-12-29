# Client guide

[Getting started](../README.md) · [Migrating to 0.3](compatibility.md) · [Testing](testing.md)

Start with `fetch_arrow` and `next_batch`, `execute_command` for DDL, or `export`
for validated files. The prepared/admitted APIs support applications that persist
intent and authorize dispatch and recovery separately.

## Configuration and credentials

`Config` sets the endpoint, bearer credentials, database and operation timeout.
Query-local settings apply only to that query. The default `tls` feature enables
HTTPS with system trust. Configured transports disable redirects, proxy discovery and automatic
retries. `Config::pool` sets idle connection limits for both HTTP transports;
defaults are two connections per host with a two-second idle lifetime.

Both `Endpoint::parse(url)?` and `Endpoint::parse_https(url)?` require HTTPS.
Only use `Endpoint::parse_insecure_http(url)?` for isolated HTTP fixtures. A plain
HTTP connection exposes bearer tokens and query data to anyone on the path.
See [RFC 6750, section 5.3](https://www.rfc-editor.org/rfc/rfc6750#section-5.3).

Reuse the client. Clones share connection pools, admission lanes and the byte
budget. `client.with_bearer(new_token)?` creates a view with new credentials and
those same resources; existing clones and prepared executions keep their original
credentials. Applications acquire and refresh tokens. Tokens are syntax-checked
and redacted from debug output. The examples read `ANTALYA_TOKEN`.

Clients with JWT receiver constraints use `with_jwt_receiver(profile, token)`
instead, so changing credentials also validates the new receiver profile.

## Queries and parameters

Supply application-approved SQL without a trailing semicolon or FORMAT clause.
`Query::parameter` accepts strings or a `Parameter::{String,Int64,UInt64,Bool,Null}`.
Match the SQL placeholder type, for example `{value:Nullable(Int64)}`. String
escaping distinguishes a literal backslash-N from the server's null encoding.

To bound work at the server, apply `query.max_execution_time(30)?` before host
authorization. The argument is a positive number of seconds. The helper sets
`max_execution_time`, `timeout_before_checking_execution_speed=0` and
`timeout_overflow_mode=throw` together. Review later settings for overrides.
[ClickHouse checks elapsed time at processing points](https://clickhouse.com/resources/engineering/high-concurrency-sizing-user-analytics),
so a query can exceed the requested time. Keep a client deadline with room for
completion checks. The helper is opt-in because accounts may restrict settings.

For HTTP request construction without Arrow, disable default features and use
`Query::build_request` or `build_command_request`. The latter omits FORMAT for
DDL. A caller-owned HTTP client supplies transport policy and completion checks.

## Results and completion

`Execution::next_batch()` yields provisional `BudgetedBatch` values, then checks
completion before returning `None`. Inspect `outcome()` for
`Running`, `Succeeded`, `Failed`, `Cancelled` or `Unknown`. A failure to verify
completion returns a typed error and leaves the result `Unknown`.

For a UI that displays results before confirmation, call
`next_provisional_batch()` until `None`, retain the execution, and call
`confirm_completion()`. The outcome stays `Running` and admission remains held
until confirmation. Calling confirmation before data EOF returns an error.

| Strategy | Requirements and behavior |
|---|---|
| `FlushFirst` (default) | Permitted logging settings and SELECT on `system.query_log`. Attempts `SYSTEM FLUSH LOGS query_log`, then polls. |
| `ObserveOnly` | Same logging requirements, without an explicit flush. Allow for the server's publication interval: 7.5 seconds in the fixtures. |
| `InBand` | Framing-capable server. High-level Arrow completion is verified from the response. See [framed completion](#measured-arrow-transport-and-framed-completion). |

Query-log verification matches the query ID, a private random marker and, for
authorized requests, the principal. It requires one start, one finish, no
exception and an exact decoded row count. Lookups include a date lower bound
based on preparation time minus one day. Data and verification requests need
backend affinity behind a load balancer. `InBand` avoids that requirement for
normal completion; cancellation and recovery still use query-log observation.

`readonly=2` can use `ObserveOnly` when query logging is permitted. `readonly=1`
locks required settings, so the client returns the server refusal promptly.
Logging, framing and Arrow compression settings are reserved by the client.

`refresh_progress()` observes the matching `system.processes` entry. `cancel()`
issues KILL for the query ID and private marker, then verifies termination; it
requires KILL permission. If cancellation races with server success, discarded
output remains unconfirmed and can be reconciled separately.

`max_active_queries` limits local admission. Dropping an ordinary execution
releases its local slot without sending KILL. Use server-side workload limits
to bound total server concurrency across clients and abandoned requests.

Three contracts apply throughout the API:

- Received batches are provisional until completion is confirmed. Transport EOF
  and HTTP status alone cannot establish a complete result.
- Dropping a future or execution does not confirm remote cancellation. Recovery
  observes the original operation; the library never automatically replays it.
- The application authorizes SQL, settings, data access and recovery. Credentials
  authenticate requests; a receipt records identity rather than granting access.

## Resource limits and diagnostics

Start with `ResourceLimits::default()` and `ExecutionLimits::default()`, then
chain setters such as `.max_active_queries(4)` and `.max_rows(10_000)` on the
respective values. Attach them with `Config::resources` and
`Config::execution_limits`. The client validates these settings together.

`Config::timeout` bounds the entire operation, including admission, time spent
processing batches, and completion verification. The default is 60 seconds.
`read_timeout` optionally limits an inactive streaming/control response read;
successful reads reset it, and cancelled borrowed polls preserve it. It covers
plain/framed Arrow, admitted responses, exports and control HTTP requests.
Convenience commands use the operation deadline; raw cursors require
caller-managed deadlines.

`capacity_wait_timeout` gives a reservation blocked by retained output a
one-second wait budget by default. Pending network reads
keep their reservations, but waiting on those reads uses the operation deadline.
A waiter observing only active work resets its retention wait budget. Zero refuses immediately under retention pressure; a longer
value allows more backpressure. Cancelling and restarting a reservation wait can
restart this timer, but cannot extend the operation deadline.

A retained-output wait expiring reports `ErrorKind::LimitExceeded` /
`Cause::CapacityTimeout`. The blocking output may belong to any query sharing the
client, including another clone or credential view. Read inactivity reports
`Cause::ReadTimeout`. Reaching the total operation deadline reports
`ErrorKind::Timeout` / `Cause::Timeout`, including while waiting for byte capacity.

| Configuration | Defaults | Scope |
|---|---|---|
| `ResourceLimits` | 16 active data, 64 queued per lane, 4 control, 2 export tasks | Shared by client views; zero queue capacity refuses excess work immediately |
| `max_retained_bytes` | 64 MiB | Accounted batches, pending read reservations and export buffers |
| `ExecutionLimits` | 1M rows, 65536 batches, 512 MiB cumulative, 16 MiB per batch | Per stream/export; exports also enforce their wire-byte limit |
| `PoolOptions` | 2 idle connections/host, 2s idle lifetime | Per transport |

Reservations are atomic and acquired before reading/decoding. A blocked large
claim leaves free capacity available to smaller claims; admission is not FIFO.
The high-level reader reserves `max_batch_bytes` before waiting for data. Query
admission and pending-read concurrency are separate limits. With no other byte
reservations, at most
`min(max_active_queries, max_retained_bytes / max_batch_bytes)` reads can hold
reservations at once (integer division). **Defaults admit 16 queries but fund
only four simultaneous reads**: 64 MiB / 16 MiB. Retained output, exports and
admitted decoder buffers reduce the capacity available for those reads.

For up to 16 pending reads, a 64 MiB budget with 4 MiB maximum batches, or a
256 MiB budget with 16 MiB maximum batches, provides the reservation capacity
before other storage is counted. Lower the batch limit only when actual batches
fit it; allow additional shared capacity for output consumers keep.

Consume and drop batches to stream more than the shared budget. Collecting results
requires room for the collection plus the next full reservation. `BudgetedBatch`
dereferences to `RecordBatch`; retain its wrapper while using its arrays. Wrapper
clones share a lease. Pending reservations survive cancellation of a batch poll.
`into_untracked()` transfers accounting responsibility to the caller; extracting
raw array clones also leaves the wrapper's lifetime accounting. The budget covers
accounted storage, not every transport/decoder allocation or process RSS.

Admitted readers track frames, schemas and dictionaries separately from returned
output. A nested claim that cannot fit even after external output is released
returns `Cause::Capacity`, avoiding internal allocation cycles. This conservative
check may refuse a reader while a peer could later release its state. The reader
discards buffered data and leaves its result unconfirmed.

`Execution::metrics()`, `CommandReport` and `ExportReport` expose timings and typed
failures. Phases overlap: use the total duration rather than adding phase values.
`Error::kind()` gives a category; `phase()`, `cause()` and `source()` provide
sanitized diagnostics. Errors preserve HTTP status, numeric server codes and
static explanations for common codes. Raw server text is omitted because it can
contain SQL or credentials. `execution.server_exception_code()` exposes a numeric
code when present, including a leading code in a framed exception. Use the query
ID to investigate server logs.

For DDL, `execute_command` returns a report only on confirmed success.

```rust,no_run
# use antalya_rs::{AntalyaClient, CommandError, Query};
# async fn run(client: &AntalyaClient, query: Query) -> Result<(), CommandError> {
let report = client.execute_command(query).await?;
println!("Confirmed in {:?}", report.metrics.total);
# Ok(())
# }
```

`CommandError::BeforeDispatch` indicates that the command was never sent. The `Failed`,
`Cancelled` and `Unknown` variants carry the attempted command's report.
Use `error.report()` to inspect timings and `metrics.last_error`. A timeout
during dispatch and a setting or privilege refusal yield `Unknown`.

Choose `execute_command_report` if you want to handle all outcomes explicitly.
Only pre-dispatch failures return `Err` from that method. Check the returned
`outcome` or call `report.ensure_success()?` before relying on command effects.
Never call one method to retry the other after a lost reply.
Use a [prepared command](#commands-and-durable-side-effects) when you need
a receipt before dispatch.

Both direct command methods first run
`SELECT currentUser() AS principal` within the operation deadline. If this
fails, no command is sent. Every returned report includes the original
endpoint, query ID, random marker, authenticated principal and optional
log search bound in `report.receipt`. Debug output redacts these fields.
To investigate an unknown effect, use an authorized client for the same
endpoint and principal. This performs only control requests.

```rust,no_run
# use antalya_rs::{AntalyaClient, CommandReport, Error, RemoteTermination};
# async fn reconcile(client: &AntalyaClient, report: &CommandReport) -> Result<RemoteTermination, Error> {
let termination = client.confirm_termination(&report.receipt).await?;
# Ok(termination)
# }
```

A missing log record leaves the effect unknown. Keep the receipt and check
the external state before considering a retry. If the task is cancelled
before a report arrives, only a prepared command can supply a saved receipt.

## Validated IPC exports

`client.export(query, Format::Arrow | Format::ArrowStream, path, options)` writes
private temporary storage, enforces `max_bytes`, validates Arrow batches and
completion, then publishes atomically. `Overwrite::Forbid` is the default.
`Replace` overwrites only after validation. Bounded blocking workers perform
filesystem operations. A two-message queue carries charged copies of at most
64 KiB.

Validation always reserves
`2 * max_batch_bytes + 512 KiB` for encoded data, expanded data and metadata,
even when the requested compression is `None`. A file also needs its footer
throughout decoding, adding `max(64 KiB, max_batch_bytes)`. At default limits
this is 32.5 MiB for a stream and 48.5 MiB for a file. If the shared budget
cannot fit the reservation, the client returns `Phase::Validation` with
`Cause::Capacity` before creating a temporary file or sending a query.
Otherwise the worker holds the reservation during validation after spooling.

The effective file limit is the smaller of `ExportOptions::max_bytes` (1 GiB)
and `ExecutionLimits::max_total_bytes` (512 MiB), so **the default is 512 MiB**.
The latter also limits cumulative decoded storage. The default 1,000,000 rows,
65,536 batches and 16 MiB per batch still apply. To allow larger reports, set
the relevant execution limits as well as the file limit.

Exports request uncompressed IPC by default or Zstd with `Config::arrow_compression`.
They retain the received bytes. Validation checks schema, layouts, dictionaries
and declared expansion before decoding. IPC messages allow 64 KiB of metadata.
File footers are capped at the larger of 64 KiB and `max_batch_bytes`. For
compatibility with servers returning compressed IPC, exports accept Zstd and
LZ4 frames. LZ4 output is counted with a bounded read before Arrow decodes it.
Codec scratch, dictionary state and transient allocations also consume process memory.

Cancellation before the commit decision preserves the destination. A commit
already in progress may finish after the future is dropped. Worker cleanup keeps
its permit until it finishes. Publication provides atomic visibility; power-loss
durability requires the appropriate filesystem guarantees.

## Recovery and prepared execution

`confirm_termination()` observes the original query with a fresh bounded deadline
and returns `RemoteTermination::{Succeeded,Failed,Cancelled}` when proven.
It leaves the delivered result's outcome unchanged: proof that the server finished
cannot reconstruct lost rows.

For durable intent, `prepare_authorized_arrow` checks admission and identity before
creating a data request. Persist `recovery_receipt()` before `start()`. Dropping a
prepared value sends no data query; journal latency consumes the original deadline.
Restore trusted receipt fields with `RecoveryReceipt::restore`, including
`log_since()` via `with_log_since`, and use a client on the same endpoint to observe
termination. Receipts without a date bound search older logs without that filter.
Correct host clocks that differ by more than one day.

For separate synchronous dispatch, call `ready_transport().await` to establish a
dedicated HTTP/1 connection without sending the query. Revalidate host authority,
then call `admit()`. The request is handed to the ready transport before this
returns; response polling only receives data. Expiry or unavailable transport
refuses admission. A connection failure racing admission remains uncertain.
Async methods require a Tokio runtime with I/O and timers enabled.

## Receiver expiry profiles

`Config::jwt_receiver(profile, bearer)` binds credentials to a host-reviewed
receiver expiry policy. The host must enforce signature validation, exact
issuer/audience, `username_claim=sub`, required expiry, `verifier_leeway=0`, no
token cache, and bounded server-clock lag at every entry point. Local claim
parsing constrains sending; the server authenticates the token. This profile does
not implement revocation or distributed owner fencing.

`with_jwt_receiver(profile, bearer)` keeps shared resources and existing
preparations intact. A current credential view can observe an older receipt and
apply the proof to its original response owner.

`admit_arrow_before(unix_seconds)` requires
`exp + maximum_clock_lag_seconds + 1` to fit the host admission deadline, and checks
local expiry and the original principal. The extra second covers timestamp
precision. Integer expiry is restricted to `1..=u32::MAX`. Tokens are limited to
8 KiB, decoded headers to 1 KiB, payloads to 4 KiB, and objects to 32 distinct
members. Duplicate claims, unsupported critical extensions and ambiguous expiry
are rejected. Plain `admit`, `admit_ipc` and `admit_arrow` omit this receiver guard.

## Admitted transport and IPC frames

`AdmittedResponse::next_chunk()` yields leased response bytes without control
requests. `ReadyExecution::admit_ipc()` selects an IPC framer and checks room for
a maximum frame plus a wire chunk before dispatch. `into_ipc()` can also select
framing on a response before any raw bytes have been consumed.

`AdmittedIpc::next_frame()` yields leased encoded bytes, metadata and body. Partial
framing survives cancelled polls. Each frame allows 64 KiB metadata,
`max_batch_bytes` body and eight prefix bytes. FlatBuffers verification bounds
depth (32), tables (4096) and apparent size (256 KiB). Invalid lengths/layouts,
missing or repeated schemas, compressed batches, truncation and trailing bytes
after EOS are rejected. `declared_rows()` counts untrusted declarations; use the
Arrow decoder to validate values and exact row counts.

## Admitted Arrow decoding

`ReadyExecution::admit_arrow()` selects `AdmittedArrow::next_batch()`, which yields
`BudgetedBatch` values without terminal-control I/O. It validates schema features,
layouts and values before delivery. Input frames retain leases through shared
Arrow buffers; separate reservations cover decoded values, schema conversion and
dictionary growth. Dictionary replacement preserves earlier returned batches.

Schema work, each batch and total dictionaries are bounded by `max_batch_bytes`.
Logical array/dictionary lengths are bounded to eight times that value. Returned
batches include a conservative schema charge; shared buffers may be charged more
than once. `shared_schema()` clones only the schema Arc: separately account for
`schema_bytes()` if retaining that clone beyond its decoder.

After clean decoded EOF, explicitly call `confirm_completion()`, authorizing its
control I/O separately when required by the host. Alternatively, call
`client.observe_terminal(&receipt)` through a separately admitted current client,
then `accept_completion(&observation)` on the original owner. The opaque
observation binds the original receipt, principal, row count and terminal proof;
local acceptance checks the original operation deadline. Foreign observations
leave the owner intact.

`accept_termination` and `confirm_termination` support recovery after discarded
output. An admitted slot is released only after proven remote termination and
response EOF or discard. Early stop evidence retains the slot while unread data
remains. Dropping an unresolved admitted response quarantines its slot. Retain the
owner when possible. If it has been dropped, recover the original receipt and
authorize observation separately.

```rust,no_run
# use antalya_rs::{AntalyaClient, Error, RecoveryReceipt};
# async fn recover(client: &AntalyaClient, receipt: &RecoveryReceipt) -> Result<bool, Error> {
let proof = client.observe_terminal(receipt).await?;
let released = client.release_quarantined(&proof);
# Ok(released)
# }
```

The original shared pool releases the matching slot once. A foreign observation,
a live owner or a repeated release returns `false`. Mere observation leaves
capacity unchanged. By default, the slot stays quarantined until the host
supplies a matching terminal observation. Releasing it cannot recover
discarded rows. `cancel()` invalidates
delivery before requesting remote cancellation; cancelling that future keeps the
slot quarantined. A new client does not recover an outstanding-work ledger.

A trusted host can also call
`client.release_quarantined_after_fence(&receipt)` if it has independent
evidence that this exact request cannot be running or arrive later. For
example, a gateway may durably record that it rejected the request before
forwarding and cannot replay it. A timeout, disconnect or empty log lookup
is insufficient. This call trusts the host and performs no network check.
A mistaken release can exceed admission limits. It restores one dropped
slot in the original shared pool, leaves the command outcome unchanged
and grants no permission to retry.

## Commands and durable side effects

For DDL requiring durable intent, use `prepare_authorized_command` with
`Format::Json`. Persist its receipt, then choose either driver:

- `start()` returns `CommandExecution`; `run()` sends once and returns a report.
  After interruption, `reconcile()` observes the original receipt with a fresh
  deadline. Repeated `run()` calls do not redispatch.
- `ready_transport().await` followed by `admit_before(unix_seconds)` sends under
  the reviewed receiver guard. Plain `admit()` omits that guard. Read response
  chunks, observe the receipt separately, then call `accept_termination`.

A command's effect can be proven after a lost reply using its exact terminal
receipt. An unresolved dispatched owner holds its slot. After drop, the same
[`release_quarantined` procedure](#admitted-arrow-decoding) applies to that slot.
Recover the durable outstanding-work ledger
before admitting work after a restart. Absence of a log record remains Unknown,
including for a prepared operation that might never have been sent.

Neither `execute_command()` nor `execute_command_report()` provides a durable pre-dispatch
receipt or retained recovery owner. Bound parameter/setting counts and values,
database names and generic token sizes in the application; request construction
can copy these inputs.

## Raw transport escape hatches

`client.fetch_bytes` returns an unvalidated upstream cursor using configured
credentials. The caller supplies admission, total deadlines, IPC validation and
completion checks. Prefer `export` for files and `fetch_arrow` for decoded results.

## Host authorization

`AuthorizedRequest` freezes approved SQL, parameters, settings, destination,
format, expected principal and receipt ID. Construct a new request after a new
host authorization decision to change them. Configured authorized preparation
checks the target, format and server's `currentUser()`; it rejects a configured
database that would alter an unspecified frozen database. Revalidate expiry and
revocation before dispatch and recovery.

## SQL helpers

`sql::{Catalog, Hybrid, ExportPart}` build catalog, Hybrid table and Parquet export
commands. Identifiers and values are quoted separately. Catalog credentials travel
in the SQL body; treat DDL and stored metadata as sensitive. Both fixtures test
masking in responses, SQL-visible metadata and query-log fields.

`client.capabilities().await?` checks engines/settings and the supported server
family for these helpers: 26.6 from 26.6.8.20004 and 26.8 from 26.8.34.20001.
Later patches within those families are accepted; other families need crate
qualification. Ordinary query execution does not use this helper version gate.
Use `execute_command()` and propagate its errors for DDL. Iceberg metadata updates
and Puffin operations belong to a separate `iceberg-rust` integration.

## Measured Arrow transport and framed completion

High-level metrics distinguish HTTP body/request wait (`transfer`), Arrow
validation/decoding, and NDJSON/base64 processing (`framing`). Transfer includes
server execution and scheduling. `wire_bytes` counts HTTP entity bytes, excluding
headers and network overhead. Use the profiling example for deployment timings.

`InBand` selects `JSONEachPacketBase64` around ArrowStream. Completion requires
the response query ID, the expected base64 content type, valid Arrow data, final
counter-bearing progress matching decoded rows, and clean HTTP EOF. Exceptions,
duplicate/trailing packets and truncation fail verification. It completes without
a query-log round trip or fallback.

The default 26.6 fixture lacks `framing_output_format`; use the separate compatible
fixture to qualify this mode. Commands and admitted transports reject `InBand`
before dispatch. Query logging remains enabled for explicit recovery/cancellation.
The measured decoder validates metadata, layouts and dictionary growth. By default
it requests uncompressed IPC and rejects compressed bodies before expansion.

### Optional Zstd IPC compression

```rust,no_run
# use antalya_rs::{AntalyaClient, ArrowCompression, Config, Credentials, Endpoint};
# fn example() -> Result<(), antalya_rs::Error> {
let config = Config::new(
    Endpoint::parse("http://localhost:8123")?,
    Credentials::bearer("token")?,
).arrow_compression(ArrowCompression::Zstd);
let client = AntalyaClient::new(config)?;
# Ok(()) }
```

This option applies to high-level Arrow `Execution` with either completion mode
and to [validated exports](#validated-ipc-exports). Raw and admitted transport
keep their existing profiles. HTTP content compression stays disabled. Per-query
settings cannot override `output_format_arrow_compression_method`.
High-level streaming accepts uncompressed responses and refuses LZ4 and unknown codecs.

Before Arrow sees a compressed message, the client buffers at most one IPC
message, bounds its metadata to 64 KiB and its encoded body to
`max_batch_bytes`, and checks all buffer offsets and declared expanded lengths.
Their sum must fit `max_batch_bytes`; the existing logical-layout and dictionary
growth checks then run against those expanded lengths. Arrow's Zstd decoder
uses bounded single-shot decompression and checks actual output length. The
same terminal proof, cancellation and retained-batch rules still apply.

A pending compressed read reserves `2 * max_batch_bytes + 512 KiB` atomically
from `ResourceLimits::max_retained_bytes`, covering encoded staging, expanded
output and metadata scratch. Invalid capacity is rejected when constructing the
client. Returned batches release unused reservation and retain their ordinary
storage charge. At the default limits, this allows one pending compressed read
per shared client rather than four uncompressed reads. This budget is not a
process-RSS bound: HTTP buffers, codec context, schema/dictionary state and runtime
allocations also exist. Retain the `BudgetedBatch` owner while using its arrays.

Compression adds CPU and staging costs and may reduce bytes transferred; benchmark
your data and concurrency before enabling it. `decode` includes preflight and
decompression, while `wire_bytes` retains its HTTP-entity meaning. The Arrow
[compression format](https://arrow.apache.org/docs/format/Columnar.html#compression)
and Zstd's [single-shot memory model](https://github.com/facebook/zstd/wiki/Using-libzstd-in-a-memory-constrained-environment)
explain the bounds used here.

See [testing](testing.md) for fixture versions and reproducible commands.
