%%%-------------------------------------------------------------------
%% @doc MSSQL test fixture for the smoke test.
%%
%% Starts the shared container and creates one database,
%% `sss-v3-` plus 32 hex digits. Does not pool fixtures. Does not
%% install the schema or start a store; those are later phases.
%% Does not drop the container.
%%
%% `start/0` must run in the process that will query. An odbc
%% connection is owned by the process that called `odbc:connect`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_mssql_fixture).

%% OTP 29 deprecates the whole odbc module. The plan requires it.
-compile({nowarn_deprecated_function, [{odbc, sql_query, 3}]}).

-export([start/0, stop/1, create_user/2, password/1]).

-spec start() -> {ok, map()} | {error, term()}.
start() ->
    case application:ensure_all_started(crypto) of
        {ok, _} ->
            start_1();
        {error, Reason} ->
            {error, {crypto, Reason}}
    end.

start_1() ->
    case sql_stream_store_mssql_container:ensure_started() of
        ok ->
            Database = database_name(),
            case sql_stream_store_mssql_container:create_database(Database) of
                ok ->
                    case sql_stream_store_mssql_container:connect(Database) of
                        {ok, Conn, String} ->
                            {ok, #{
                                fixture => sql_stream_store_mssql_fixture,
                                connection => Conn,
                                database => Database,
                                connection_string => String,
                                max_long_column_size =>
                                    sql_stream_store_mssql_container:max_long_column_size()
                            }};
                        {error, Reason} ->
                            _ = sql_stream_store_mssql_container:drop_database(Database),
                            {error, Reason}
                    end;
                {error, Reason} ->
                    _ = sql_stream_store_mssql_container:drop_database(Database),
                    {error, Reason}
            end;
        {error, _} = Error ->
            Error
    end.

-spec stop(map()) -> ok | {error, term()}.
stop(#{connection := Conn, database := Database}) ->
    sql_stream_store_mssql_container:disconnect(Conn),
    sql_stream_store_mssql_container:drop_database(Database).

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
