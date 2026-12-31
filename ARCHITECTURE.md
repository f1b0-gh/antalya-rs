# Query completion

The [client](src/lib.rs) uses a [connection configuration](src/config.rs) and starts a [query execution](src/execution.rs). The [receiver](src/receiver.rs) delivers Arrow batches as they arrive. A batch proves that some rows arrived. A client publishing a report needs the final query result as well.

## Ownership and failures

The application chooses a completion strategy and owns the destination. The client tracks query progress and bounds resource use. If the stream fails or the server reports a late failure, the application must handle the error before publishing the report. The [export module](src/export.rs) implements the file output path.

See the [client guide](docs/client.md) and [cancellation tests](tests/client_cancellation.rs).
