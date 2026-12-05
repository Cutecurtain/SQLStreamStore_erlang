-module(mssql_operations_SUITE).

%% MSSQL-only operations from `MsSqlStreamStoreV3AcceptanceTests`.
%% Not a copy of the shared acceptance suites. The two timing tests have
%% no assertions and are not here.
%%
%% `end_per_testcase` calls the MSSQL fixture when a fixture was started.

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-compile({nowarn_deprecated_function, [{odbc, sql_query, 3}]}).

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    'Can_drop_all'/1,
    'Can_check_schema'/1,
    'When_schema_is_not_created_then_should_be_indicated'/1,
    'Can_export_database_creation_script'/1,
    'Can_use_multiple_schemas'/1,
    'Can_Not_Read_When_No_Rights'/1,
    'Can_Not_Read_When_Rights'/1,
    'Can_Not_Append_When_No_Rights'/1,
    'Can_Append_When_Rights'/1,
    'When_table_exists_and_no_version_property_then_current_version_is_1'/1
]).

-define(DENIED_APPEND, "The EXECUTE permission was denied on the object 'NewStreamMessages'").
-define(DENIED_READ, "The SELECT permission was denied").

suite() ->
    [{timetrap, {minutes, 10}}].

all() ->
    [
        'Can_drop_all',
        'Can_check_schema',
        'When_schema_is_not_created_then_should_be_indicated',
        'Can_export_database_creation_script',
        'Can_use_multiple_schemas',
        'Can_Not_Read_When_No_Rights',
        'Can_Not_Read_When_Rights',
        'Can_Not_Append_When_No_Rights',
        'Can_Append_When_Rights',
        'When_table_exists_and_no_version_property_then_current_version_is_1'
    ].

init_per_testcase(Case, Config) ->
    pal_factory(Config),
    case fixture_schema(Case) of
        none ->
            Config;
        hook ->
            {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
            [{fixture, Fixture} | Config];
        Schema ->
            {ok, Fixture} = sql_stream_store_mssql_fixture:start(Schema),
            [{fixture, Fixture} | Config]
    end.

end_per_testcase(_Case, Config) ->
    case proplists:get_value(fixture, Config) of
        undefined ->
            ok;
        Fixture ->
            ok = sql_stream_store_mssql_fixture:stop(Fixture)
    end,
    Config.

fixture_schema('Can_export_database_creation_script') ->
    none;
fixture_schema('Can_drop_all') ->
    "abc";
fixture_schema('When_schema_is_not_created_then_should_be_indicated') ->
    "notcreated";
fixture_schema(_) ->
    hook.

%% Schema `abc`. `drop_all` succeeds. A surviving `NewStreamMessages`
%% type is what `DropAll.sql` does. Do not assert the type is gone.
'Can_drop_all'(Config) ->
    Fixture = fixture(Config),
    "abc" = maps:get(schema, Fixture),
    ok = sql_stream_store_mssql_store:drop_all(store(Config)),
    Type = query(Fixture, "SELECT name FROM sys.table_types WHERE name = 'NewStreamMessages'"),
    ct:pal("NewStreamMessages_after_drop_all=~p", [Type]),
    ok.

'Can_check_schema'(Config) ->
    Result = sql_stream_store_mssql_store:check_schema(store(Config)),
    ct:pal("check_schema=~p", [Result]),
    {ok, #{current_version := 3, expected_version := 3, match := true}} = Result.

'When_schema_is_not_created_then_should_be_indicated'(Config) ->
    "notcreated" = maps:get(schema, fixture(Config)),
    ok = sql_stream_store_mssql_store:drop_all(store(Config)),
    Result = sql_stream_store_mssql_store:check_schema(store(Config)),
    ct:pal("check_schema=~p", [Result]),
    {ok, #{current_version := 0, expected_version := 3, match := false}} = Result.

%% Does not open a connection. The strings are the file after the `dbo` replace.
'Can_export_database_creation_script'(_Config) ->
    Opened = atomics:new(1, [{signed, false}]),
    {ok, Pid} = sql_stream_store_mssql_store:start(#{
        schema => "custom_schema",
        connect => fun() ->
            atomics:add(Opened, 1, 1),
            error(opened_connection)
        end
    }),
    Store = sql_stream_store:store(sql_stream_store_mssql_store, Pid),
    try
        Script = sql_stream_store_mssql_store:get_schema_creation_script(Store),
        {ok, File} = file:read_file(script_path("CreateSchema.sql")),
        Expected = binary:replace(File, <<"dbo">>, <<"custom_schema">>, [global]),
        ct:pal("schema_script_bytes=~p", [byte_size(Script)]),
        Expected = Script,
        0 = atomics:get(Opened, 1)
    after
        ok = sql_stream_store_mssql_store:dispose(Pid)
    end.

%% One database, two schemas. Neither sees the other's streams.
'Can_use_multiple_schemas'(Config) ->
    Fixture = fixture(Config),
    "dbo" = maps:get(schema, Fixture),
    Dbo = store(Config),
    {ok, Baz} = sql_stream_store_mssql_fixture:start_schema(Fixture, "baz"),
    Msg1 = sql_stream_store_acceptance:message(1),
    Msg2 = sql_stream_store_acceptance:message(2),
    {ok, #append_result{current_version = 0}} =
        sql_stream_store:append_to_stream(Dbo, <<"stream-1">>, ?EXPECTED_VERSION_NO_STREAM, [Msg1]),
    {ok, #append_result{current_version = 0}} =
        sql_stream_store:append_to_stream(Baz, <<"stream-1">>, ?EXPECTED_VERSION_NO_STREAM, [Msg2]),
    {ok, #append_result{}} =
        sql_stream_store:append_to_stream(
            Dbo, <<"stream-dbo">>, ?EXPECTED_VERSION_NO_STREAM, [sql_stream_store_acceptance:message(3)]
        ),
    {ok, #append_result{}} =
        sql_stream_store:append_to_stream(
            Baz, <<"stream-baz">>, ?EXPECTED_VERSION_NO_STREAM, [sql_stream_store_acceptance:message(4)]
        ),
    DboIds = stream_ids(Dbo),
    BazIds = stream_ids(Baz),
    ct:pal("dbo_streams=~p baz_streams=~p", [DboIds, BazIds]),
    [<<"stream-1">>, <<"stream-dbo">>] = lists:sort(DboIds),
    [<<"stream-1">>, <<"stream-baz">>] = lists:sort(BazIds),
    false = lists:member(<<"stream-baz">>, DboIds),
    false = lists:member(<<"stream-dbo">>, BazIds),
    DboMessage = read_message_id(Dbo, <<"stream-1">>),
    BazMessage = read_message_id(Baz, <<"stream-1">>),
    DboMessage = Msg1#new_stream_message.message_id,
    BazMessage = Msg2#new_stream_message.message_id,
    stream_not_found = read_status(Dbo, <<"stream-baz">>),
    stream_not_found = read_status(Baz, <<"stream-dbo">>),
    {ok, 1} = sql_stream_store:read_head_position(Dbo),
    {ok, 1} = sql_stream_store:read_head_position(Baz).

'Can_Not_Read_When_No_Rights'(Config) ->
    User = "can_not_read",
    ok = sql_stream_store_mssql_fixture:create_user(fixture(Config), User),
    Msg = sql_stream_store_acceptance:message(1),
    {ok, #append_result{}} =
        sql_stream_store:append_to_stream(
            store(Config), <<"stream-1">>, ?EXPECTED_VERSION_ANY, [Msg]
        ),
    {ok, UserStore} = sql_stream_store_mssql_fixture:store_for(fixture(Config), User),
    {error, Reason} = sql_stream_store:read_stream_forwards(
        UserStore, <<"stream-1">>, ?STREAM_VERSION_START, 1, true
    ),
    ct:pal("no_rights_read=~p", [Reason]),
    true = lists:any(fun(Text) -> string:find(Text, ?DENIED_READ) =/= nomatch end, server_texts(Reason)).

'Can_Not_Read_When_Rights'(Config) ->
    User = "can_read",
    Fixture = fixture(Config),
    ok = sql_stream_store_mssql_fixture:create_user(Fixture, User),
    ok = sql_stream_store_mssql_store:grant_read(store(Config), User),
    Msg = sql_stream_store_acceptance:message(1),
    {ok, #append_result{}} =
        sql_stream_store:append_to_stream(
            store(Config), <<"stream-1">>, ?EXPECTED_VERSION_ANY, [Msg]
        ),
    {ok, UserStore} = sql_stream_store_mssql_fixture:store_for(Fixture, User),
    {ok, #read_stream_page{status = success, messages = [Message]}} =
        sql_stream_store:read_stream_forwards(
            UserStore, <<"stream-1">>, ?STREAM_VERSION_START, 1, true
        ),
    Got = Message#stream_message.message_id,
    Got = Msg#new_stream_message.message_id.

'Can_Not_Append_When_No_Rights'(Config) ->
    User = "can_not_append",
    ok = sql_stream_store_mssql_fixture:create_user(fixture(Config), User),
    {ok, UserStore} = sql_stream_store_mssql_fixture:store_for(fixture(Config), User),
    {error, Reason} = sql_stream_store:append_to_stream(
        UserStore,
        <<"stream-1">>,
        ?EXPECTED_VERSION_ANY,
        [sql_stream_store_acceptance:message(1)]
    ),
    ct:pal("no_rights_append=~p", [Reason]),
    Texts = server_texts(Reason),
    ct:pal("no_rights_server_message=~p", [Texts]),
    true = lists:any(fun(Text) -> lists:prefix(?DENIED_APPEND, Text) end, Texts).

'Can_Append_When_Rights'(Config) ->
    User = "can_append",
    Fixture = fixture(Config),
    ok = sql_stream_store_mssql_fixture:create_user(Fixture, User),
    ok = sql_stream_store_mssql_store:grant_append(store(Config), User),
    {ok, UserStore} = sql_stream_store_mssql_fixture:store_for(Fixture, User),
    {ok, #append_result{}} = sql_stream_store:append_to_stream(
        UserStore,
        <<"stream-1">>,
        ?EXPECTED_VERSION_ANY,
        [sql_stream_store_acceptance:message(1)]
    ).

%% Table exists, no extended property named `version`.
%% Current version 1, expected 3, match false.
'When_table_exists_and_no_version_property_then_current_version_is_1'(Config) ->
    Fixture = fixture(Config),
    Drop = query(Fixture,
        "IF EXISTS (SELECT NULL FROM sys.extended_properties "
        "WHERE major_id = OBJECT_ID('dbo.Streams') AND name = N'version' AND minor_id = 0) "
        "EXEC sp_dropextendedproperty "
        "@name = N'version', "
        "@level0type = N'SCHEMA', @level0name = N'dbo', "
        "@level1type = N'TABLE', @level1name = N'Streams'"
    ),
    ct:pal("drop_version_property=~p", [Drop]),
    true = query_ok(Drop),
    Props = query(Fixture,
        "SELECT name FROM sys.extended_properties "
        "WHERE major_id = OBJECT_ID('dbo.Streams') AND name = N'version'"
    ),
    ct:pal("version_property=~p", [Props]),
    Result = sql_stream_store_mssql_store:check_schema(store(Config)),
    ct:pal("check_schema=~p", [Result]),
    {ok, #{current_version := 1, expected_version := 3, match := false}} = Result.

pal_factory(Config) ->
    Factory = sql_stream_store_ct:store_factory(Config),
    ct:pal("store_factory=~p", [Factory]),
    {sql_stream_store_mssql_fixture, start, []} = Factory.

fixture(Config) ->
    proplists:get_value(fixture, Config).

store(Config) ->
    maps:get(store, fixture(Config)).

stream_ids(Store) ->
    {ok, #list_streams_page{stream_ids = Ids}} =
        sql_stream_store:list_streams(Store, 10, undefined),
    Ids.

read_message_id(Store, StreamId) ->
    {ok, #read_stream_page{status = success, messages = [Message]}} =
        sql_stream_store:read_stream_forwards(Store, StreamId, ?STREAM_VERSION_START, 10, true),
    Message#stream_message.message_id.

read_status(Store, StreamId) ->
    {ok, #read_stream_page{status = Status}} =
        sql_stream_store:read_stream_forwards(Store, StreamId, ?STREAM_VERSION_START, 10, true),
    Status.

query(Fixture, Sql) ->
    odbc:sql_query(
        maps:get(connection, Fixture),
        Sql,
        sql_stream_store_mssql_container:command_timeout()
    ).

query_ok({updated, _}) ->
    true;
query_ok({selected, _, _}) ->
    true;
query_ok(List) when is_list(List) ->
    lists:all(fun query_ok/1, List);
query_ok(_) ->
    false.

script_path(Name) ->
    filename:join(code:priv_dir(sql_stream_store_mssql), Name).

%% Same strip as the call spike. ODBC prefixes
%% `[Microsoft][ODBC Driver 18 for SQL Server][SQL Server]`.
server_texts(Reason) ->
    [server_message(error_message(Item)) || Item <- error_items(Reason)].

error_items(List) when is_list(List) ->
    case io_lib:printable_list(List) of
        true ->
            [List];
        false ->
            lists:append([error_items(Item) || Item <- List])
    end;
error_items({_State, _Native, _Message} = Item) ->
    [Item];
error_items(Other) ->
    [Other].

error_message({_State, _Native, Message}) ->
    Message;
error_message(Message) ->
    Message.

server_message(Message) ->
    Text = to_list(Message),
    case string:find(Text, "[SQL Server]") of
        nomatch ->
            Text;
        Found ->
            string:slice(Found, length("[SQL Server]"))
    end.

to_list(Bin) when is_binary(Bin) ->
    case unicode:characters_to_list(Bin, {utf16, little}) of
        List when is_list(List) ->
            List;
        _ ->
            binary_to_list(Bin)
    end;
to_list(List) when is_list(List) ->
    List;
to_list(Other) ->
    lists:flatten(io_lib:format("~p", [Other])).
