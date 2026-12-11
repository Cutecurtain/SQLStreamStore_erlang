%%%-------------------------------------------------------------------
%% @doc MSSQL test fixture.
%%
%% Starts the shared container and creates one database,
%% `sss-v3-` plus 32 hex digits. Does not pool fixtures. Does not
%% drop the container itself. The test run removes it at the end.
%%
%% `start/0` connects in the calling process. Smoke and the spike
%% query that connection. Do not move it. The store gen_server opens
%% its own connections.
%%
%% Acceptance `Prepare` is `drop_all` then `create_schema_if_not_exists`,
%% so identity starts at 0. Schema is `dbo` unless a test passes another.
%% The clock fun is read on each operation, so `set_utc_now` is visible
%% after the store starts.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_mssql_fixture).

%% OTP 29 deprecates the whole odbc module. The plan requires it.
-compile({nowarn_deprecated_function, [{odbc, sql_query, 3}]}).

-export([
    start/0,
    start/1,
    stop/1,
    create_user/2,
    password/1,
    store_for/2,
    start_schema/2
]).

-spec start() -> {ok, map()} | {error, term()}.
start() ->
    start("dbo").

%% One new database, schema installed. `start/0` is `dbo`. The CT hook
%% keeps calling `start/0`. A test that needs `abc` or `notcreated` calls
%% `start/1`. That is still one database, not a second server.
-spec start(string()) -> {ok, map()} | {error, term()}.
start(Schema) when is_list(Schema) ->
    case application:ensure_all_started(crypto) of
        {ok, _} ->
            start_1(Schema);
        {error, Reason} ->
            {error, {crypto, Reason}}
    end.

start_1(Schema) ->
    case sql_stream_store_mssql_container:ensure_started() of
        ok ->
            Database = database_name(),
            case sql_stream_store_mssql_container:create_database(Database) of
                ok ->
                    %% CreateSchema sets READ_COMMITTED_SNAPSHOT, which waits
                    %% for every other session in the database. Connect the
                    %% caller's session after that, still in this process.
                    start_store(Database, Schema);
                {error, Reason} ->
                    _ = sql_stream_store_mssql_container:drop_database(Database),
                    {error, Reason}
            end;
        {error, _} = Error ->
            Error
    end.

start_store(Database, Schema) ->
    Tracking = atomics:new(1, [{signed, true}]),
    atomics:put(Tracking, 1, 0),
    Clock = ets:new(sql_stream_store_mssql_clock, [set, public]),
    ets:insert(Clock, {utc_now, fun() -> erlang:system_time(microsecond) end}),
    GetUtcNow = fun() ->
        [{utc_now, Fun}] = ets:lookup(Clock, utc_now),
        Fun()
    end,
    Connect = fun() ->
        sql_stream_store_mssql_container:connect(Database)
    end,
    case sql_stream_store_mssql_store:start(#{
        connect => Connect,
        get_utc_now => GetUtcNow,
        disable_deletion_tracking => Tracking,
        schema => Schema
    }) of
        {ok, Pid} ->
            Store = sql_stream_store:store(sql_stream_store_mssql_store, Pid),
            case prepare(Store) of
                ok ->
                    case sql_stream_store_mssql_container:connect(Database) of
                        {ok, Conn, String} ->
                            {ok, caller_map(
                                Database, Conn, String, Store, GetUtcNow, Clock, Tracking, Schema
                            )};
                        {error, Reason} ->
                            _ = sql_stream_store_mssql_store:dispose(Pid),
                            _ = sql_stream_store_mssql_container:drop_database(Database),
                            {error, Reason}
                    end;
                {error, Reason} ->
                    _ = sql_stream_store_mssql_store:dispose(Pid),
                    _ = sql_stream_store_mssql_container:drop_database(Database),
                    {error, Reason}
            end;
        {error, Reason} ->
            _ = sql_stream_store_mssql_container:drop_database(Database),
            {error, Reason}
    end.

caller_map(Database, Conn, String, Store, GetUtcNow, Clock, Tracking, Schema) ->
    ets:insert(Clock, {connection, Conn}),
    ets:insert(Clock, {extra_stores, []}),
    #{
        fixture => sql_stream_store_mssql_fixture,
        connection => Conn,
        database => Database,
        connection_string => String,
        max_long_column_size =>
            sql_stream_store_mssql_container:max_long_column_size(),
        store => Store,
        get_utc_now => GetUtcNow,
        set_utc_now => fun(Fun) when is_function(Fun, 0) ->
            true = ets:insert(Clock, {utc_now, Fun}),
            ok
        end,
        min_position => 0,
        max_subscription_count => 500,
        disable_deletion_tracking => false,
        set_disable_deletion_tracking => fun(true) ->
                atomics:put(Tracking, 1, 1);
            (false) ->
                atomics:put(Tracking, 1, 0)
        end,
        schema => Schema,
        clock => Clock,
        deletion_tracking => Tracking
    }.

%% `MsSqlStreamStoreV3Fixture.Prepare`: drop, then create. Identity starts at 0.
prepare(Store) ->
    case sql_stream_store_mssql_store:drop_all(Store) of
        ok ->
            sql_stream_store_mssql_store:create_schema_if_not_exists(Store);
        {error, _} = Error ->
            Error
    end.

-spec stop(map()) -> ok | {error, term()}.
stop(#{database := Database} = Fixture) ->
    lists:foreach(fun dispose_store/1, extra_stores(Fixture)),
    dispose_store(maps:get(store, Fixture, undefined)),
    sql_stream_store_mssql_container:disconnect(current_connection(Fixture)),
    sql_stream_store_mssql_container:drop_database(Database).

%% `MsSqlStreamStoreV3Fixture.StoreFor`. Same database, same schema, same
%% clock, same deletion-tracking flag. Does not prepare. Preparing would
%% drop the schema the first store just filled.
-spec store_for(map(), string()) -> {ok, sql_stream_store:store()} | {error, term()}.
store_for(Fixture, User) when is_list(User) ->
    case open_store(Fixture, maps:get(schema, Fixture), user_connect(Fixture, User)) of
        {ok, Store} ->
            track_store(Fixture, Store),
            {ok, Store};
        {error, _} = Error ->
            Error
    end.

%% A second schema on the fixture's database. Not a second database.
%% `CreateSchema` runs `ALTER DATABASE ... SET READ_COMMITTED_SNAPSHOT`,
%% which waits for every other session. The caller's connection is
%% closed for that batch and opened again afterwards. Does prepare this
%% schema only: `drop_all` then `create_schema_if_not_exists`.
-spec start_schema(map(), string()) -> {ok, sql_stream_store:store()} | {error, term()}.
start_schema(Fixture, Schema) when is_list(Schema) ->
    ok = disconnect_caller(Fixture),
    case open_store(Fixture, Schema, sa_connect(Fixture)) of
        {ok, Store} ->
            case prepare(Store) of
                ok ->
                    case reconnect_caller(Fixture) of
                        ok ->
                            track_store(Fixture, Store),
                            {ok, Store};
                        {error, Reason} ->
                            dispose_store(Store),
                            {error, Reason}
                    end;
                {error, Reason} ->
                    dispose_store(Store),
                    _ = reconnect_caller(Fixture),
                    {error, Reason}
            end;
        {error, Reason} ->
            _ = reconnect_caller(Fixture),
            {error, Reason}
    end.

open_store(Fixture, Schema, Connect) ->
    case sql_stream_store_mssql_store:start(#{
        connect => Connect,
        get_utc_now => maps:get(get_utc_now, Fixture),
        disable_deletion_tracking => maps:get(deletion_tracking, Fixture),
        schema => Schema
    }) of
        {ok, Pid} ->
            {ok, sql_stream_store:store(sql_stream_store_mssql_store, Pid)};
        {error, _} = Error ->
            Error
    end.

sa_connect(#{database := Database}) ->
    fun() -> sql_stream_store_mssql_container:connect(Database) end.

user_connect(#{database := Database}, User) ->
    Password = password(User),
    fun() -> sql_stream_store_mssql_container:connect(Database, User, Password) end.

disconnect_caller(Fixture) ->
    sql_stream_store_mssql_container:disconnect(current_connection(Fixture)),
    ok.

reconnect_caller(#{database := Database, clock := Clock}) ->
    case sql_stream_store_mssql_container:connect(Database) of
        {ok, Conn, _String} ->
            ets:insert(Clock, {connection, Conn}),
            ok;
        {error, _} = Error ->
            Error
    end.

current_connection(#{connection := Fallback, clock := Clock}) ->
    case ets:lookup(Clock, connection) of
        [{connection, Conn}] ->
            Conn;
        [] ->
            Fallback
    end;
current_connection(#{connection := Conn}) ->
    Conn.

track_store(#{clock := Clock}, Store) ->
    Stores = case ets:lookup(Clock, extra_stores) of
        [{extra_stores, List}] ->
            List;
        [] ->
            []
    end,
    true = ets:insert(Clock, {extra_stores, [Store | Stores]}),
    ok.

extra_stores(#{clock := Clock}) ->
    case ets:lookup(Clock, extra_stores) of
        [{extra_stores, Stores}] ->
            Stores;
        [] ->
            []
    end;
extra_stores(_) ->
    [].

dispose_store({store, _, Pid}) ->
    sql_stream_store_mssql_store:dispose(Pid);
dispose_store(Pid) when is_pid(Pid) ->
    sql_stream_store_mssql_store:dispose(Pid);
dispose_store(_) ->
    ok.

%% Matches `MsSqlStreamStoreV3Fixture.CreateUser`. Login, then user in
%% that database. Does not grant `db_datareader`, `db_datawriter`, or
%% `EXECUTE`. Password is `{user}@1EasyPassword`.
-spec create_user(map(), string()) -> ok | {error, term()}.
create_user(#{connection := Conn, database := Database}, User) when is_list(User) ->
    Password = password(User),
    Sql =
        "USE [" ++ Database ++ "];" ++
        "IF SUSER_ID('" ++ User ++ "') IS NULL CREATE LOGIN [" ++ User ++
        "] WITH PASSWORD='" ++ Password ++ "';" ++
        "IF DATABASE_PRINCIPAL_ID('" ++ User ++ "') IS NULL CREATE USER [" ++
        User ++ "] FOR LOGIN [" ++ User ++ "];",
    query_result(odbc_query(Conn, Sql)).

-spec password(string()) -> string().
password(User) ->
    User ++ "@1EasyPassword".

odbc_query(Conn, Sql) ->
    odbc:sql_query(Conn, Sql, sql_stream_store_mssql_container:command_timeout()).

query_result({updated, _}) ->
    ok;
query_result(Results) when is_list(Results) ->
    case lists:all(fun is_updated/1, Results) of
        true ->
            ok;
        false ->
            {error, {unexpected_result, Results}}
    end;
%% `USE [db]` on a connection already in that database is SQLSTATE 01000
%% native 5701, "Changed database context". ADO.NET does not fail the
%% command. It is not an error from CREATE LOGIN / CREATE USER.
query_result({error, {"01000", 5701, _}}) ->
    ok;
query_result({error, Reason}) ->
    {error, Reason};
query_result(Other) ->
    {error, {unexpected_result, Other}}.

is_updated({updated, _}) ->
    true;
is_updated(_) ->
    false.

database_name() ->
    "sss-v3-" ++ binary_to_list(hex(crypto:strong_rand_bytes(16))).

hex(Bin) ->
    << <<(hex_digit(N)):8>> || <<N:4>> <= Bin >>.

hex_digit(N) when N < 10 ->
    $0 + N;
hex_digit(N) ->
    $a + N - 10.
