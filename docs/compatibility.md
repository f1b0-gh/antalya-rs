# Migrating to 0.3

Version 0.3.0 is a GitHub-only release. Update the Git tag or replace the
registry dependency in your application's `Cargo.toml`.

```toml
[dependencies]
antalya-rs = { git = "https://github.com/f1b0-gh/antalya-rs.git", tag = "v0.3.0" }
```

If you use a path dependency, check out the tag and update any version
requirement to match 0.3.0. Refresh your
application lockfile and check your application with its normal features.
See the [client guide](client.md) for the full execution contracts.

## Changes since 0.2

`CommandReport` gains a required `receipt: RecoveryReceipt` field. Update
exhaustive patterns to include `..` and provide an authentic receipt when
constructing a report. Both direct command methods issue one additional
`SELECT currentUser() AS principal` before dispatch, within the original timeout.
An identity failure returns a pre-dispatch error. Allow that query in access
policies and test fixtures. See [receipt recovery](client.md#commands-and-durable-side-effects).

Export validation also has a [larger memory reservation](client.md#validated-ipc-exports).
Check custom byte budgets before upgrading. The default budget fits either format.

## Upgrading from 0.1.1

The changes below also apply if you are upgrading directly from 0.1.1.
A registry update alone leaves 0.1.1 callers on the old behavior. Check the
resolved source in your application's lockfile. On 0.1.1, enforce HTTPS before
parsing the endpoint and check the command outcome even when `await?` succeeds.

### Command results

`execute_command` returns `Result<CommandReport, CommandError>`. Only a
confirmed success reaches the `Ok` branch. Change functions that propagate
the old `Error` to handle `CommandError` or wrap it in your application error.

| Result | Meaning | Caller action |
| --- | --- | --- |
| `Ok(report)` | Confirmed success | Use the report for metrics. |
| `BeforeDispatch(error)` | The command was never sent. | Check configuration, admission and identity verification. |
| `Failed(report)` | The server reported failure. | Inspect the report and reconcile any partial effects. |
| `Cancelled(report)` | Cancellation was confirmed. | Account for any effects before resubmitting. |
| `Unknown(report)` | The reply or terminal proof was inconclusive. | Reconcile before considering any retry. |

If your code matches every outcome on the old report, switch that call to
`execute_command_report`. A timeout during dispatch now produces an unknown
report with timings and a data error. Both APIs dispatch at most once.
Calling the other API after a timeout could repeat a side effect. For
durable recovery, [prepare the command](client.md#commands-and-durable-side-effects)
and persist its receipt before dispatch.

### Endpoints and features

`Endpoint::parse` requires HTTPS, including for loopback hosts. The default
features include `tls` and `arrow`. If you disable default features, select
`tls` for the built-in HTTPS transport. For an isolated fixture using plain
HTTP, explicitly call `Endpoint::parse_insecure_http`. This also applies
when restoring a receipt. Keep the decision in trusted configuration.
Never fall back to cleartext after a parsing or connection failure.

### Configuration

Replace external struct literals for `ResourceLimits`, `ExecutionLimits`,
`PoolOptions`, `TerminalPolicy` and `ExportOptions` with `default()` and
the setters named after their fields. Fields remain readable. The types
are non-exhaustive so that future releases can add options.

```rust
use antalya_rs::{ExecutionLimits, ResourceLimits};

let resources = ResourceLimits::default()
    .max_active_queries(4)
    .max_queued_queries(0);
let limits = ExecutionLimits::default()
    .max_rows(100_000)
    .max_batch_bytes(8 * 1024 * 1024);
```

As before, `AntalyaClient::new` validates the combined settings. See
[resource limits](client.md#resource-limits-and-diagnostics) for the budgets.

## Compatibility decisions

| Area | Recommendation | Reason |
| --- | --- | --- |
| Outcomes | Keep the outcome enum exhaustive. | Exhaustive matches help callers handle every terminal state. |
| Export budgets | Keep the effective 512 MiB and one million rows. In a future policy, distinguish file bytes from decoded bytes and expose both defaults. | Lowering the 1 GiB file ceiling would affect callers that raised only their execution limits. Raising the execution limits would increase memory exposure. |
| Remote work | Keep server timeouts explicit and require evidence before returning quarantined capacity. | A server may restrict settings. Dropping a future gives no assurance that the server stopped. |
| Completion cost | Keep `FlushFirst` until representative latency and request counts are measured. | `ObserveOnly` depends on asynchronous log visibility. `InBand` requires a compatible server and covers only high-level Arrow reads. |
| Dependencies | Test a compatible ClickHouse range first. Keep exact Arrow alignment until both ends of a proposed range pass consumer and IPC checks. | Public Arrow types and the guarded decoder depend on the resolved versions. The current [qualification matrix](testing.md#arrow-compatibility) enforces exact pins. |
| Compiler floor | Test older Rust versions against all four feature combinations before lowering the minimum. | A lower minimum expands support independently of the API changes. |
