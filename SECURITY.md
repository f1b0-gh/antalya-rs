# Security

## Reporting a vulnerability

Use [GitHub private vulnerability reporting](https://github.com/f1b0-gh/antalya-rs/security/advisories/new)
if it is available. If you cannot submit a private report, ask the maintainer
for a private channel in an issue. Keep exploit details and affected deployments
out of public issues.

Include the crate version or revision, enabled features, Rust version, server
build, and a minimal reproduction with synthetic data. Describe the expected
and observed outcomes. Remove bearer tokens, private URLs, production SQL,
customer data, recovery receipts, and server logs containing secrets.

## Deployment guidance

- Use the default `tls` feature and `Endpoint::parse` for bearer-authenticated requests.
  The application controls which destinations and queries it authorizes.
- Treat batches as provisional until confirmed. Propagate `execute_command`
  errors or check `CommandReport::ensure_success` for report-based APIs.
  Reconcile an unknown outcome before considering another attempt.
- Apply server limits as well as client limits. A lost connection can leave
  work running at the server. Keep recovery receipts in trusted storage.
- Use the validated export and streaming APIs when processing IPC data.
  Callers of raw transports own validation and resource limits.

See the [client guide](docs/client.md) for the trust boundaries and
[testing guide](docs/testing.md) for the qualified dependency and server versions.
