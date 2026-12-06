-module(sqlite_operations_SUITE).

%% File isolation. Not an acceptance group. Not a copy of the MSSQL
%% operations cases: there is no schema version and no grant to deny.
%%
%% `end_per_testcase` calls this app's fixture. The factory must be
%% this app's. If the root hook wins, the match fails and the case stops.

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    second_create_schema_if_not_exists_does_not_fail/1,
    second_temp_file_does_not_see_first_streams/1
]).

suite() ->
    [{timetrap, {minutes, 2}}].

all() ->
    [
        second_create_schema_if_not_exists_does_not_fail,
        second_temp_file_does_not_see_first_streams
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

pal_factory(Config) ->
    Factory = sql_stream_store_ct:store_factory(Config),
    ct:pal("store_factory=~p", [Factory]),
    {sql_stream_store_sqlite_fixture, start, []} = Factory.

fixture(Config) ->
    proplists:get_value(fixture, Config).

store_pid(#{store := {store, sql_stream_store_sqlite_store, Pid}}) when is_pid(Pid) ->
    Pid.

memory_path(Path) ->
    Lower = string:lowercase(Path),
    string:find(Lower, ":memory:") =/= nomatch orelse
        string:find(Lower, "mode=memory") =/= nomatch.
