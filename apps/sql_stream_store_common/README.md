# sql_stream_store_common

Shared behaviour, records, and the functions you call once a store is running. A PostgreSQL, MySQL, SQL Server, SQLite, in-memory, or HTTP application gives you the store. This application does not open a database.

## Depend

This comes in with whichever store you depend on. You do not usually list it yourself.

## Usage

Start a store from one of the other applications, then wrap the pid:

```erlang
-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

Store = sql_stream_store:store(sql_stream_store_postgres_store, Pid),

{ok, #append_result{current_version = 0}} = sql_stream_store:append_to_stream(
    Store,
    <<"orders-1">>,
    ?EXPECTED_VERSION_NO_STREAM,
    [
        #new_stream_message{
            message_id = <<"00000000-0000-0000-0000-000000000001">>,
            type = <<"OrderPlaced">>,
            json_data = <<"{\"id\":1}">>,
            json_metadata = <<"{}">>
        }
    ]
),

{ok, Page} = sql_stream_store:read_stream_forwards(
    Store,
    <<"orders-1">>,
    ?STREAM_VERSION_START,
    10,
    true
),

ok = sql_stream_store:dispose(Store).
```

`?EXPECTED_VERSION_ANY` is `-2`. `?EXPECTED_VERSION_NO_STREAM` is `-3`. Those numbers match the SQL functions. Do not change them.

`json_data` and `json_metadata` are binaries. A read with prefetch `false` leaves `json_data` unset and fills `get_json_data` with a fun. Call `sql_stream_store:get_json_data/1`.

Subscriptions are eventually consistent. `subscribe_to_stream/7` and `subscribe_to_all/6` take the store, a starting version or position, a message fun, an optional dropped fun, an optional caught-up fun, and a prefetch flag. `dispose_subscription/1` drops the subscription. `dispose/1` drops the ones still attached to the store.

The other calls on `sql_stream_store` are delete, metadata, read-all, list streams, and head position. Each store README shows how to obtain the pid.
