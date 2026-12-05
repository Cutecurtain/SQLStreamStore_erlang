-module(postgres_store_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    suite/0,
    all/0,
    init_per_testcase/2,
    end_per_testcase/2,
    append_and_read/1,
    read_all_reloads_after_position_gap/1
]).

suite() ->
    [{timetrap, {minutes, 5}}].

all() ->
    [append_and_read, read_all_reloads_after_position_gap].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_postgres_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

append_and_read(Config) ->
    Store = maps:get(store, proplists:get_value(fixture, Config)),
    Messages = [
        #new_stream_message{
            message_id = <<"00000000-0000-0000-0000-000000000001">>,
            type = <<"type">>,
            json_data = ?DEFAULT_JSON_DATA,
            json_metadata = ?DEFAULT_JSON_METADATA
        },
        #new_stream_message{
            message_id = <<"00000000-0000-0000-0000-000000000002">>,
            type = <<"type">>,
            json_data = ?DEFAULT_JSON_DATA,
            json_metadata = ?DEFAULT_JSON_METADATA
        }
    ],
    {ok, #append_result{current_version = 1}} =
        sql_stream_store:append_to_stream(Store, <<"stream-1">>, ?EXPECTED_VERSION_NO_STREAM, Messages),
    {ok, #append_result{current_version = 1}} =
        sql_stream_store:append_to_stream(Store, <<"stream-1">>, ?EXPECTED_VERSION_NO_STREAM, Messages),
    {error, wrong_expected_version} =
        sql_stream_store:append_to_stream(Store, <<"stream-1">>, ?EXPECTED_VERSION_NO_STREAM, [
            #new_stream_message{
                message_id = <<"00000000-0000-0000-0000-000000000003">>,
                type = <<"type">>,
                json_data = ?DEFAULT_JSON_DATA,
                json_metadata = ?DEFAULT_JSON_METADATA
            }
        ]),
    {ok, Page} = sql_stream_store:read_stream_forwards(
        Store,
        <<"stream-1">>,
        ?STREAM_VERSION_START,
        10,
        true
    ),
    success = Page#read_stream_page.status,
    2 = length(Page#read_stream_page.messages),
    <<"stream-1">> = (hd(Page#read_stream_page.messages))#stream_message.stream_id,
    ok.

%% A missing position is an in-flight gap. Read-all waits and reads again.
read_all_reloads_after_position_gap(Config) ->
    Fixture = proplists:get_value(fixture, Config),
    Store = maps:get(store, Fixture),
    Database = maps:get(database, Fixture),
    Messages = [
        #new_stream_message{
            message_id = <<"00000000-0000-0000-0000-000000000001">>,
            type = <<"type">>,
            json_data = ?DEFAULT_JSON_DATA,
            json_metadata = ?DEFAULT_JSON_METADATA
        },
        #new_stream_message{
            message_id = <<"00000000-0000-0000-0000-000000000002">>,
            type = <<"type">>,
            json_data = ?DEFAULT_JSON_DATA,
            json_metadata = ?DEFAULT_JSON_METADATA
        },
        #new_stream_message{
            message_id = <<"00000000-0000-0000-0000-000000000003">>,
            type = <<"type">>,
            json_data = ?DEFAULT_JSON_DATA,
            json_metadata = ?DEFAULT_JSON_METADATA
        }
    ],
    {ok, _} = sql_stream_store:append_to_stream(
        Store,
        <<"stream-1">>,
        ?EXPECTED_VERSION_NO_STREAM,
        Messages
    ),
    Row = delete_position(Database, 1),
    Connect = fun() -> sql_stream_store_postgres_container:connect(Database) end,
    {ok, Pid} = sql_stream_store_postgres_store:start(#{
        connect => Connect,
        schema => <<"dbo">>,
        get_utc_now => fun() -> erlang:system_time(microsecond) end,
        read_all_reload_ms => 0,
        on_read_all_gap => fun() -> insert_message(Connect, Row) end
    }),
    GapStore = sql_stream_store:store(sql_stream_store_postgres_store, Pid),
    try
        {ok, Page} = sql_stream_store:read_all_forwards(GapStore, ?POSITION_START, 10, true),
        3 = length(Page#read_all_page.messages),
        [0, 1, 2] = [Message#stream_message.position || Message <- Page#read_all_page.messages]
    after
        ok = sql_stream_store:dispose(GapStore)
    end.

delete_position(Database, Position) ->
    {ok, Conn} = sql_stream_store_postgres_container:connect(Database),
    try
        {ok, _, [Row]} = epgsql:equery(
            Conn,
            "SELECT stream_id_internal, stream_version, position, message_id, created_utc, "
            "type, json_data, json_metadata FROM dbo.messages WHERE position = $1",
            [Position]
        ),
        {ok, 1} = epgsql:equery(Conn, "DELETE FROM dbo.messages WHERE position = $1", [Position]),
        Row
    after
        epgsql:close(Conn)
    end.

insert_message(Connect, Row) ->
    {ok, Conn} = Connect(),
    try
        Result = epgsql:equery(
            Conn,
            "INSERT INTO dbo.messages (stream_id_internal, stream_version, position, message_id, "
            "created_utc, type, json_data, json_metadata) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)",
            tuple_to_list(Row)
        ),
        case Result of
            {ok, 1} ->
                ok;
            {ok, _} ->
                ok;
            Other ->
                error({insert_gap_row, Other})
        end
    after
        epgsql:close(Conn)
    end.
