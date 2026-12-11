# sql_stream_store_acceptance

Shared acceptance tests. One function per Fact or Theory row in `tests/SqlStreamStore.AcceptanceTests`. The store suites call these functions. The assertions are not forked per database.

This is not a library to depend on, and it is not published. A production application should not list it.

## Running

From the repository root, `rebar3 ct` runs these cases against PostgreSQL. Each other store has a suite under its own `test/` directory that calls the same functions. HTTP wrappers live in `apps/sql_stream_store_http/ct` and skip the cases that cannot pass against the HAL server.

The two C# subscription tests that start hundreds of subscribers and hang in CI are not ported. The prefetch-off reads and the dispose cases run.
