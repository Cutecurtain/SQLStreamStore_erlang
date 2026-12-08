-module(sqlite_operations_SUITE).

%% File isolation, and the argument guards the acceptance suite does
%% not call. Not an acceptance group. Not a copy of the MSSQL
%% operations cases: there is no schema version and no grant to deny.
%%
%% `end_per_testcase` calls this app's fixture. The factory must be
%% this app's. If the root hook wins, the match fails and the case stops.

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    second_create_schema_if_not_exists_does_not_fail/1,
    second_temp_file_does_not_see_first_streams/1,
    read_all_forwards_from_minus_one_is_badarg/1,
    read_all_backwards_from_minus_one_reads_from_the_end/1,
    max_count_zero_is_badarg/1,
    omitted_json_metadata_reads_back_as_empty/1
]).

suite() ->
    [{timetrap, {minutes, 2}}].

all() ->
    [
        second_create_schema_if_not_exists_does_not_fail,
        second_temp_file_does_not_see_first_streams,
        read_all_forwards_from_minus_one_is_badarg,
        read_all_backwards_from_minus_one_reads_from_the_end,
        max_count_zero_is_badarg,
        omitted_json_metadata_reads_back_as_empty
    ].

init_per_testcase(_Case, Config) ->
    pal_factory(Config),
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    case proplists:get_value(fixture, Config) of
        undefined ->
            ok;
        Fixture ->
            ok = sql_stream_store_sqlite_fixture:stop(Fixture)
    end,
    Config.

%% The fixture already called `create_schema_if_not_exists` once on this
%% file. The second call goes through the store function, not a raw exec.
second_create_schema_if_not_exists_does_not_fail(Config) ->
    Fixture = fixture(Config),
    Path = maps:get(path, Fixture),
    true = filelib:is_regular(Path),
    false = memory_path(Path),
    ok = sql_stream_store_sqlite_store:create_schema_if_not_exists(store_pid(Fixture)).

%% A second fixture is a different temp file. It must not see the first
%% file's stream. Not the same path, not `:memory:`, not a shared
%% connection, not shared cache.
second_temp_file_does_not_see_first_streams(Config) ->
    First = fixture(Config),
    FirstStore = maps:get(store, First),
    StreamId = <<"stream-1">>,
    {ok, #append_result{}} = sql_stream_store:append_to_stream(
        FirstStore,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [sql_stream_store_acceptance:message(1)]
    ),
    {ok, #read_stream_page{status = success}} =
        sql_stream_store:read_stream_forwards(
            FirstStore, StreamId, ?STREAM_VERSION_START, 1, true
        ),
    {ok, Second} = sql_stream_store_ct:start_fixture(Config),
    try
        assert_isolated(First, Second, StreamId)
    after
        ok = sql_stream_store_sqlite_fixture:stop(Second)
    end.

assert_isolated(First, Second, StreamId) ->
    FirstPath = maps:get(path, First),
    SecondPath = maps:get(path, Second),
    ct:pal("first_path=~s second_path=~s", [FirstPath, SecondPath]),
    true = FirstPath =/= SecondPath,
    true = filelib:is_regular(FirstPath),
    true = filelib:is_regular(SecondPath),
    false = memory_path(FirstPath),
    false = memory_path(SecondPath),
    true = maps:get(connection, First) =/= maps:get(connection, Second),
    true = store_pid(First) =/= store_pid(Second),
    SecondStore = maps:get(store, Second),
    {ok, #read_stream_page{status = stream_not_found}} =
        sql_stream_store:read_stream_forwards(
            SecondStore, StreamId, ?STREAM_VERSION_START, 10, true
        ),
    {ok, #list_streams_page{stream_ids = Ids}} =
        sql_stream_store:list_streams(SecondStore, 20, undefined),
    false = lists:member(StreamId, Ids).

%% Forwards `-1` is not the start. The SQL predicate is `position >=
%% @position`, so this used to return every message. Stream forwards
%% is the same rule.
read_all_forwards_from_minus_one_is_badarg(Config) ->
    Store = store(Config),
    StreamId = <<"stream-1">>,
    {ok, #append_result{}} = sql_stream_store:append_to_stream(
        Store,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [sql_stream_store_acceptance:message(1)]
    ),
    {error, badarg} = sql_stream_store:read_all_forwards(Store, ?POSITION_END, 10, true),
    {error, badarg} = sql_stream_store:read_stream_forwards(
        Store, StreamId, ?STREAM_VERSION_END, 10, true
    ).

%% `-1` stays the backwards end sentinel. The page starts at the head,
%% not at position -1, and the appended message is on it.
read_all_backwards_from_minus_one_reads_from_the_end(Config) ->
    Store = store(Config),
    StreamId = <<"stream-1">>,
    Message = sql_stream_store_acceptance:message(1),
    {ok, #append_result{current_position = Position}} = sql_stream_store:append_to_stream(
        Store,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [Message]
    ),
    {ok, Page} = sql_stream_store:read_all_backwards(Store, ?POSITION_END, 10, true),
    [Read] = Page#read_all_page.messages,
    Position = Read#stream_message.position,
    Position = Page#read_all_page.from_position,
    backward = Page#read_all_page.direction,
    ExpectedId = Message#new_stream_message.message_id,
    ExpectedId = Read#stream_message.message_id,
    ?DEFAULT_JSON_METADATA = Read#stream_message.json_metadata,
    {ok, StreamPage} = sql_stream_store:read_stream_backwards(
        Store, StreamId, ?STREAM_VERSION_END, 1, true
    ),
    [StreamRead] = StreamPage#read_stream_page.messages,
    ExpectedId = StreamRead#stream_message.message_id.

max_count_zero_is_badarg(Config) ->
    Store = store(Config),
    StreamId = <<"stream-1">>,
    {error, badarg} = sql_stream_store:read_all_forwards(Store, ?POSITION_START, 0, true),
    {error, badarg} = sql_stream_store:read_all_backwards(Store, ?POSITION_END, 0, true),
    {error, badarg} = sql_stream_store:read_stream_forwards(
        Store, StreamId, ?STREAM_VERSION_START, 0, true
    ),
    {error, badarg} = sql_stream_store:read_stream_backwards(
        Store, StreamId, ?STREAM_VERSION_END, 0, true
    ).

%% The field is left unset, so it is `undefined`, not `<<>>`. The
%% stored value is `""`. A JSON null argument is the same bind.
omitted_json_metadata_reads_back_as_empty(Config) ->
    Store = store(Config),
    StreamId = <<"stream-1">>,
    Omitted = #new_stream_message{
        message_id = sql_stream_store_acceptance:message_id(1),
        type = <<"type">>,
        json_data = ?DEFAULT_JSON_DATA
    },
    undefined = Omitted#new_stream_message.json_metadata,
    NullMeta = #new_stream_message{
        message_id = sql_stream_store_acceptance:message_id(2),
        type = <<"type">>,
        json_data = ?DEFAULT_JSON_DATA,
        json_metadata = null
    },
    {ok, #append_result{}} = sql_stream_store:append_to_stream(
        Store,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [Omitted, NullMeta]
    ),
    {ok, #read_stream_page{messages = [First, Second]}} =
        sql_stream_store:read_stream_forwards(
            Store, StreamId, ?STREAM_VERSION_START, 10, true
        ),
    <<>> = First#stream_message.json_metadata,
    <<>> = Second#stream_message.json_metadata.

pal_factory(Config) ->
    Factory = sql_stream_store_ct:store_factory(Config),
    ct:pal("store_factory=~p", [Factory]),
    {sql_stream_store_sqlite_fixture, start, []} = Factory.

fixture(Config) ->
    proplists:get_value(fixture, Config).

store(Config) ->
    maps:get(store, fixture(Config)).

store_pid(#{store := {store, sql_stream_store_sqlite_store, Pid}}) when is_pid(Pid) ->
    Pid.

memory_path(Path) ->
    Lower = string:lowercase(Path),
    string:find(Lower, ":memory:") =/= nomatch orelse
        string:find(Lower, "mode=memory") =/= nomatch.
