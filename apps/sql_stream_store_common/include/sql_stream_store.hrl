%% Records and sentinels shared by stream store implementations.
%% Numeric sentinels match the SQL functions. Do not change them.

-define(EXPECTED_VERSION_NO_STREAM, -3).
-define(EXPECTED_VERSION_ANY, -2).
-define(EXPECTED_VERSION_EMPTY_STREAM, -1).

-define(STREAM_VERSION_START, 0).
-define(STREAM_VERSION_END, -1).
-define(STREAM_VERSION_NONE, undefined).

-define(POSITION_START, 0).
-define(POSITION_END, -1).
-define(POSITION_NONE, undefined).

-define(EMPTY_HEAD, -1).
-define(SCHEMA_VERSION, 1).

-define(DELETED_STREAM_ID, <<"$deleted">>).
-define(STREAM_DELETED_TYPE, <<"$stream-deleted">>).
-define(MESSAGE_DELETED_TYPE, <<"$message-deleted">>).
-define(STREAM_METADATA_TYPE, <<"$stream-metadata">>).

%% C# AcceptanceTests default payloads, including whitespace.
-define(DEFAULT_JSON_DATA, <<"{ \"data\": \"data\" }">>).
-define(DEFAULT_JSON_METADATA, <<"{ \"meta\": \"data\" }">>).

-record(new_stream_message, {
    message_id :: binary(),
    type :: binary(),
    json_data :: binary(),
    json_metadata :: binary()
}).

-record(stream_message, {
    stream_id :: binary(),
    message_id :: binary(),
    stream_version :: integer(),
    position :: integer(),
    created_utc :: integer(),
    type :: binary(),
    json_metadata :: binary() | undefined,
    json_data :: binary() | undefined,
    get_json_data :: fun(() -> {ok, binary() | undefined}) | undefined
}).

-record(append_result, {
    current_version :: integer(),
    current_position :: integer()
}).

-record(read_stream_page, {
    stream_id :: binary(),
    status :: success | stream_not_found,
    from_stream_version :: integer(),
    next_stream_version :: integer(),
    last_stream_version :: integer(),
    last_stream_position :: integer(),
    direction :: forward | backward,
    is_end :: boolean(),
    messages :: [#stream_message{}],
    read_next :: fun(() -> {ok, #read_stream_page{}} | {error, term()}) | undefined
}).

-record(read_all_page, {
    from_position :: integer(),
    next_position :: integer(),
    is_end :: boolean(),
    direction :: forward | backward,
    messages :: [#stream_message{}],
    read_next :: fun(() -> {ok, #read_all_page{}} | {error, term()}) | undefined
}).

-record(list_streams_page, {
    stream_ids :: [binary()],
    continuation_token :: binary() | undefined,
    next :: fun(() -> {ok, #list_streams_page{}} | {error, term()}) | undefined
}).

-record(stream_metadata, {
    stream_id :: binary(),
    metadata_stream_version :: integer(),
    max_age :: integer() | undefined,
    max_count :: integer() | undefined,
    metadata_json :: binary() | undefined
}).

-record(set_stream_metadata_result, {
    current_version :: integer()
}).

%% `tab` is the shared ETS state. Last version, last position, and page size
%% live there so a caller can read them while the worker is inside a callback.
-record(stream_subscription, {
    pid :: pid() | undefined,
    name :: binary() | undefined,
    stream_id :: binary(),
    last_version :: integer() | undefined,
    max_count_per_read :: pos_integer() | undefined,
    tab :: ets:tid() | undefined
}).

-record(all_stream_subscription, {
    pid :: pid() | undefined,
    name :: binary() | undefined,
    last_position :: integer() | undefined,
    max_count_per_read :: pos_integer() | undefined,
    tab :: ets:tid() | undefined
}).
