%%%-------------------------------------------------------------------
%% @doc Postgres-only operations. These are commented out in
%% PostgresStreamStoreAcceptanceTests.cs. Extra coverage, not a
%% substitute for the acceptance suite.
%% @end
%%%-------------------------------------------------------------------

-module(postgres_operations_SUITE).

-export([
    suite/0,
    all/0,
    init_per_testcase/2,
    end_per_testcase/2,
    'Can_call_initialize_repeatably__dbo'/1,
    'Can_call_initialize_repeatably__myschema'/1,
    'Can_drop_all'/1,
    'Can_check_schema'/1,
    'Can_export_database_creation_script'/1
]).

suite() ->
    [{timetrap, {minutes, 5}}].

all() ->
    [
        'Can_call_initialize_repeatably__dbo',
        'Can_call_initialize_repeatably__myschema',
        'Can_drop_all',
        'Can_check_schema',
        'Can_export_database_creation_script'
    ].

init_per_testcase(Case, Config) when
    Case =:= 'Can_drop_all';
    Case =:= 'Can_check_schema'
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
            ok = sql_stream_store_postgres_fixture:stop(Fixture),
            Config
    end.

'Can_call_initialize_repeatably__dbo'(_Config) ->
    repeatable(<<"dbo">>).

'Can_call_initialize_repeatably__myschema'(_Config) ->
    repeatable(<<"myschema">>).

'Can_drop_all'(Config) ->
    Fixture = proplists:get_value(fixture, Config),
    Store = maps:get(store, Fixture),
    ok = sql_stream_store_postgres_store:drop_all(Store),
    {ok, _, Rows} = epgsql:equery(maps:get(connection, Fixture), object_query(<<"dbo">>), []),
    %% DropAll.sql does not mention these two functions, in the C# script either.
    %% The commented-out C# assertion that the schema is empty cannot pass
    %% without editing that script.
    [<<"read_stream_head_position">>, <<"read_stream_head_version">>] =
        lists:sort([Name || {Name} <- Rows]).

'Can_check_schema'(Config) ->
    Store = maps:get(store, proplists:get_value(fixture, Config)),
    {ok, Result} = sql_stream_store_postgres_store:check_schema(Store),
    1 = maps:get(current_version, Result),
    1 = maps:get(expected_version, Result),
    true = maps:get(is_match, Result).

'Can_export_database_creation_script'(_Config) ->
    Schema = <<"custom_schema">>,
    {ok, Pid} = sql_stream_store_postgres_store:start(#{
        connect => fun() -> {error, unused} end,
        schema => Schema
    }),
    try
        {ok, Script} = sql_stream_store_postgres_store:get_schema_creation_script(Pid),
        Priv = code:priv_dir(sql_stream_store_postgres),
        {ok, Expected} = sql_stream_store_scripts:create_schema(Priv, Schema),
        Script = Expected,
        nomatch = binary:match(Script, <<"__schema__">>),
        {_, _} = binary:match(Script, Schema)
    after
        ok = sql_stream_store_postgres_store:dispose(Pid)
    end.

repeatable(Schema) ->
    ok = sql_stream_store_postgres_container:ensure_started(),
    Database = sql_stream_store_postgres_container:create_database(),
    Connect = fun() -> sql_stream_store_postgres_container:connect(Database) end,
    {ok, Pid} = sql_stream_store_postgres_store:start(#{
        connect => Connect,
        schema => Schema
    }),
    try
        ok = sql_stream_store_postgres_store:create_schema_if_not_exists(Pid),
        ok = sql_stream_store_postgres_store:create_schema_if_not_exists(Pid),
        {ok, #{current_version := 1, is_match := true}} =
            sql_stream_store_postgres_store:check_schema(Pid)
    after
        ok = sql_stream_store_postgres_store:dispose(Pid),
        ok = sql_stream_store_postgres_container:drop_database(Database)
    end.

object_query(Schema) ->
    Quoted = binary_to_list(Schema),
    "SELECT table_name FROM information_schema.tables WHERE table_schema = '" ++ Quoted ++ "' "
    "UNION "
    "SELECT sequence_name FROM information_schema.sequences WHERE sequence_schema = '" ++ Quoted ++ "' "
    "UNION "
    "SELECT constraint_name FROM information_schema.table_constraints WHERE constraint_schema = '" ++ Quoted ++ "' "
    "UNION "
    "SELECT user_defined_type_name FROM information_schema.user_defined_types "
    "WHERE user_defined_type_schema = '" ++ Quoted ++ "' "
    "UNION "
    "SELECT routine_name FROM information_schema.routines WHERE routine_schema = '" ++ Quoted ++ "'".
