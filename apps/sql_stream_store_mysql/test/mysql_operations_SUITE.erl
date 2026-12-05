%%%-------------------------------------------------------------------
%% @doc MySQL-only operations. These are commented out in
%% MySqlStreamStoreAcceptanceTests.cs. Extra coverage, not a
%% substitute for the acceptance suite.
%%
%% Not registered on the root CT hook. Default `rebar3 ct` stays on
%% the Postgres fixture.
%% @end
%%%-------------------------------------------------------------------

-module(mysql_operations_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    suite/0,
    all/0,
    init_per_testcase/2,
    end_per_testcase/2,
    'Can_use_multiple_databases'/1,
    'when_try_scavenge_fails_returns_negative_one'/1,
    'when_try_scavenge_skips_deleted'/1,
    'when_try_scavenge_returns_deleted_count'/1,
    'when_scavenge_fails_append_and_set_metadata_still_return'/1,
    'Can_call_initialize_repeatably'/1,
    'Can_drop_all'/1,
    'Can_check_schema'/1,
    'when_schema_version_is_missing_or_other_then_is_not_a_match'/1,
    'Can_export_database_creation_script'/1
]).

suite() ->
    [{timetrap, {minutes, 10}}].

all() ->
    [
        'Can_use_multiple_databases',
        'when_try_scavenge_fails_returns_negative_one',
        'when_try_scavenge_skips_deleted',
        'when_try_scavenge_returns_deleted_count',
        'when_scavenge_fails_append_and_set_metadata_still_return',
        'Can_call_initialize_repeatably',
        'Can_drop_all',
        'Can_check_schema',
        'when_schema_version_is_missing_or_other_then_is_not_a_match',
        'Can_export_database_creation_script'
    ].

init_per_testcase(Case, Config) when
    Case =:= 'Can_drop_all';
    Case =:= 'Can_check_schema';
    Case =:= 'when_schema_version_is_missing_or_other_then_is_not_a_match';
    Case =:= 'when_try_scavenge_returns_deleted_count';
    Case =:= 'when_scavenge_fails_append_and_set_metadata_still_return'
->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config];
init_per_testcase(_Case, Config) ->
    Config.

end_per_testcase(_Case, Config) ->
    case proplists:get_value(fixture, Config) of
        undefined ->
            Config;
        Fixture ->
            ok = sql_stream_store_mysql_fixture:stop(Fixture),
            Config
    end.

'Can_use_multiple_databases'(_Config) ->
    ok = sql_stream_store_mysql_container:ensure_started(),
    Db1 = sql_stream_store_mysql_container:create_database(),
    Db2 = sql_stream_store_mysql_container:create_database(),
    {ok, Pid1} = start_store(Db1),
    {ok, Pid2} = start_store(Db2),
    try
        Store1 = sql_stream_store:store(sql_stream_store_mysql_store, Pid1),
        Store2 = sql_stream_store:store(sql_stream_store_mysql_store, Pid2),
        ok = sql_stream_store_mysql_store:create_schema_if_not_exists(Store1),
        ok = sql_stream_store_mysql_store:create_schema_if_not_exists(Store2),
        Messages = sql_stream_store_acceptance:messages([1, 2]),
        {ok, _} = sql_stream_store:append_to_stream(
            Store1, <<"stream-1">>, ?EXPECTED_VERSION_NO_STREAM, Messages
        ),
        {ok, _} = sql_stream_store:append_to_stream(
            Store2, <<"stream-1">>, ?EXPECTED_VERSION_NO_STREAM, Messages
        ),
        {ok, 1} = sql_stream_store:read_head_position(Store1),
        {ok, 1} = sql_stream_store:read_head_position(Store2),
        [<<"stream-1">>] = stream_ids(Store1),
        [<<"stream-1">>] = stream_ids(Store2),
        2 = message_count(Store1, <<"stream-1">>),
        2 = message_count(Store2, <<"stream-1">>),
        {ok, _} = sql_stream_store:append_to_stream(
            Store1,
            <<"only-a">>,
            ?EXPECTED_VERSION_NO_STREAM,
            sql_stream_store_acceptance:messages([3])
        ),
        {ok, _} = sql_stream_store:append_to_stream(
            Store2,
            <<"only-b">>,
            ?EXPECTED_VERSION_NO_STREAM,
            sql_stream_store_acceptance:messages([4])
        ),
        Ids1 = stream_ids(Store1),
        Ids2 = stream_ids(Store2),
        true = lists:member(<<"only-a">>, Ids1),
        false = lists:member(<<"only-b">>, Ids1),
        true = lists:member(<<"only-b">>, Ids2),
        false = lists:member(<<"only-a">>, Ids2)
    after
        dispose(Pid1),
        dispose(Pid2),
        ok = sql_stream_store_mysql_container:drop_database(Db1),
        ok = sql_stream_store_mysql_container:drop_database(Db2)
    end.

'when_try_scavenge_fails_returns_negative_one'(_Config) ->
    {Pid, Ref} = start_failing_store(),
    try
        -1 = sql_stream_store_mysql_store:try_scavenge(Pid, <<"stream-1">>),
        connected = receive
            {Ref, connected} ->
                connected
        after 0 ->
            not_connected
        end
    after
        dispose(Pid)
    end.

'when_try_scavenge_skips_deleted'(_Config) ->
    {Pid, Ref} = start_failing_store(),
    try
        -1 = sql_stream_store_mysql_store:try_scavenge(Pid, ?DELETED_STREAM_ID),
        not_connected = receive
            {Ref, connected} ->
                connected
        after 0 ->
            not_connected
        end
    after
        dispose(Pid)
    end.

'when_try_scavenge_returns_deleted_count'(Config) ->
    Fixture = proplists:get_value(fixture, Config),
    Store = maps:get(store, Fixture),
    Conn = maps:get(connection, Fixture),
    {ok, _} = sql_stream_store:append_to_stream(
        Store,
        <<"stream-1">>,
        ?EXPECTED_VERSION_NO_STREAM,
        sql_stream_store_acceptance:messages([1, 2])
    ),
    %% No max_count yet. `scavenge` returns no ids.
    0 = sql_stream_store_mysql_store:try_scavenge(Store, <<"stream-1">>),
    ok = mysql:query(
        Conn,
        <<"UPDATE streams SET max_count = 1 WHERE id_original = ?">>,
        [<<"stream-1">>]
    ),
    1 = sql_stream_store_mysql_store:try_scavenge(Store, <<"stream-1">>).

'when_scavenge_fails_append_and_set_metadata_still_return'(Config) ->
    Fixture = proplists:get_value(fixture, Config),
    Store = maps:get(store, Fixture),
    Conn = maps:get(connection, Fixture),
    ok = mysql:query(Conn, <<"DROP PROCEDURE IF EXISTS scavenge">>),
    {ok, #append_result{}} = sql_stream_store:append_to_stream(
        Store,
        <<"stream-1">>,
        ?EXPECTED_VERSION_NO_STREAM,
        sql_stream_store_acceptance:messages([1])
    ),
    {ok, #set_stream_metadata_result{}} = sql_stream_store:set_stream_metadata(
        Store,
        <<"stream-1">>,
        ?EXPECTED_VERSION_NO_STREAM,
        undefined,
        undefined,
        undefined
    ).

'Can_call_initialize_repeatably'(_Config) ->
    ok = sql_stream_store_mysql_container:ensure_started(),
    Database = sql_stream_store_mysql_container:create_database(),
    {ok, Pid} = start_store(Database),
    try
        ok = sql_stream_store_mysql_store:create_schema_if_not_exists(Pid),
        ok = sql_stream_store_mysql_store:create_schema_if_not_exists(Pid),
        {ok, #{current_version := 1, expected_version := 1, is_match := true}} =
            sql_stream_store_mysql_store:check_schema(Pid)
    after
        dispose(Pid),
        ok = sql_stream_store_mysql_container:drop_database(Database)
    end.

'Can_drop_all'(Config) ->
    Fixture = proplists:get_value(fixture, Config),
    Store = maps:get(store, Fixture),
    ok = sql_stream_store_mysql_store:drop_all(Store),
    Conn = maps:get(connection, Fixture),
    {ok, _, Rows} = mysql:query(
        Conn,
        <<"SELECT routine_name FROM information_schema.routines "
          "WHERE routine_schema = DATABASE()">>
    ),
    %% DropAll.sql does not drop these. The commented-out C# assertion
    %% that the schema is empty cannot pass without editing that script.
    Leftovers = [
        <<"read_all_backwards">>,
        <<"read_all_backwards_with_data">>,
        <<"read_all_forwards">>,
        <<"read_all_forwards_with_data">>,
        <<"read_stream_backwards">>,
        <<"read_stream_backwards_with_data">>,
        <<"read_stream_forwards">>,
        <<"read_stream_forwards_with_data">>,
        <<"read_stream_head_position">>,
        <<"read_stream_head_version">>
    ],
    Leftovers = lists:sort([name_bin(Name) || [Name] <- Rows]).

'Can_check_schema'(Config) ->
    Store = maps:get(store, proplists:get_value(fixture, Config)),
    {ok, Result} = sql_stream_store_mysql_store:check_schema(Store),
    1 = maps:get(current_version, Result),
    1 = maps:get(expected_version, Result),
    true = maps:get(is_match, Result).

'when_schema_version_is_missing_or_other_then_is_not_a_match'(Config) ->
    Fixture = proplists:get_value(fixture, Config),
    Store = maps:get(store, Fixture),
    Conn = maps:get(connection, Fixture),
    ok = mysql:query(Conn, <<"ALTER TABLE streams COMMENT = '{\"version\": 2}'">>),
    {ok, Other} = sql_stream_store_mysql_store:check_schema(Store),
    2 = maps:get(current_version, Other),
    1 = maps:get(expected_version, Other),
    false = maps:get(is_match, Other),
    ok = mysql:query(Conn, <<"ALTER TABLE streams COMMENT = '{}'">>),
    {ok, Missing} = sql_stream_store_mysql_store:check_schema(Store),
    undefined = maps:get(current_version, Missing),
    1 = maps:get(expected_version, Missing),
    false = maps:get(is_match, Missing).

'Can_export_database_creation_script'(_Config) ->
    {Pid, Ref} = start_failing_store(),
    try
        {ok, Script} = sql_stream_store_mysql_store:get_schema_creation_script(Pid),
        Expected = expected_script(),
        Script = Expected,
        nomatch = binary:match(Script, <<"__schema__">>),
        Parts = script_parts(),
        Size = lists:sum([byte_size(Part) || Part <- Parts]) + length(Parts) - 1,
        Size = byte_size(Script),
        {0, _} = binary:match(Script, <<"CREATE TABLE IF NOT EXISTS streams">>),
        {_, _} = binary:match(Script, <<"CREATE PROCEDURE set_stream_metadata">>),
        not_connected = receive
            {Ref, connected} ->
                connected
        after 0 ->
            not_connected
        end
    after
        dispose(Pid)
    end.

start_store(Database) ->
    sql_stream_store_mysql_store:start(#{
        connect => fun() ->
            mysql:start_link(store_opts(Database))
        end
    }).

start_failing_store() ->
    Parent = self(),
    Ref = make_ref(),
    {ok, Pid} = sql_stream_store_mysql_store:start(#{
        connect => fun() ->
            Parent ! {Ref, connected},
            {error, forced}
        end
    }),
    {Pid, Ref}.

store_opts(Database) ->
    lists:keystore(
        query_timeout,
        1,
        sql_stream_store_mysql_container:connection_opts(Database),
        {query_timeout, 120000}
    ).

dispose(Pid) ->
    try sql_stream_store_mysql_store:dispose(Pid) of
        ok ->
            ok
    catch
        _:_ ->
            ok
    end.

stream_ids(Store) ->
    {ok, #list_streams_page{stream_ids = Ids}} =
        sql_stream_store:list_streams(Store, 10, undefined),
    Ids.

message_count(Store, StreamId) ->
    {ok, #read_stream_page{messages = Messages}} = sql_stream_store:read_stream_forwards(
        Store, StreamId, ?STREAM_VERSION_START, 10, true
    ),
    length(Messages).

name_bin(Bin) when is_binary(Bin) ->
    Bin;
name_bin(List) when is_list(List) ->
    list_to_binary(List).

expected_script() ->
    join_newlines(script_parts()).

script_parts() ->
    Priv = code:priv_dir(sql_stream_store_mysql),
    [begin
        {ok, Sql} = file:read_file(filename:join(Priv, Name ++ ".sql")),
        Sql
    end || Name <- sql_stream_store_mysql_schema:script_names()].

join_newlines([]) ->
    <<>>;
join_newlines([First | Rest]) ->
    lists:foldl(fun(Part, Acc) -> <<Acc/binary, "\n", Part/binary>> end, First, Rest).
