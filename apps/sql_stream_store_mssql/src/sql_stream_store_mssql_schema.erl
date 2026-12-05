%%%-------------------------------------------------------------------
%% @doc Installs and drops the MSSQL V3 schema.
%%
%% `CreateSchema.sql` is one batch. It has no `GO`. Do not split it.
%% The first call can surface SQLSTATE `01000` native `1945`, the
%% index key-length warning. The objects are still created. That
%% warning is success. A second call does not fail.
%%
%% If the schema is not `dbo`, `CREATE SCHEMA` runs first, as its own
%% batch. The name is interpolated the way the C# text does it.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_mssql_schema).

-compile({nowarn_deprecated_function, [{odbc, sql_query, 3}]}).

-export([create/2, drop_all/2]).

-spec create(pid(), string() | binary()) -> ok | {error, term()}.
create(Conn, Schema0) ->
    Schema = schema_name(Schema0),
    case maybe_create_schema(Conn, Schema) of
        ok ->
            Sql = sql_stream_store_mssql_scripts:read("CreateSchema", Schema),
            schema_result(query(Conn, Sql));
        {error, _} = Error ->
            Error
    end.

-spec drop_all(pid(), string() | binary()) -> ok | {error, term()}.
drop_all(Conn, Schema0) ->
    Schema = schema_name(Schema0),
    Sql = sql_stream_store_mssql_scripts:read("DropAll", Schema),
    schema_result(query(Conn, Sql)).

%% C# interpolates the name. Test schemas are simple identifiers.
maybe_create_schema(_Conn, "dbo") ->
    ok;
maybe_create_schema(Conn, Schema) ->
    Sql =
        "IF NOT EXISTS ("
        "SELECT schema_name FROM information_schema.schemata "
        "WHERE schema_name = '" ++ Schema ++ "') "
        "BEGIN EXEC sp_executesql N'CREATE SCHEMA " ++ Schema ++ "' END",
    schema_result(query(Conn, Sql)).

schema_name(Schema) when is_binary(Schema) ->
    binary_to_list(Schema);
schema_name(Schema) when is_list(Schema) ->
    Schema.

query(Conn, Sql) when is_binary(Sql) ->
    query(Conn, binary_to_list(Sql));
query(Conn, Sql) ->
    odbc:sql_query(Conn, Sql, sql_stream_store_mssql_container:command_timeout()).

%% The index key-length warning is SQLSTATE 01000 native 1945.
%% ADO.NET does not fail the command. The objects are created.
schema_result({error, {"01000", 1945, _}}) ->
    ok;
schema_result({error, Reason}) ->
    {error, Reason};
schema_result({updated, _}) ->
    ok;
schema_result({selected, _, _}) ->
    ok;
schema_result(List) when is_list(List) ->
    schema_results(List);
schema_result(Other) ->
    {error, {unexpected_result, Other}}.

schema_results([]) ->
    ok;
schema_results([{error, {"01000", 1945, _}} | Rest]) ->
    schema_results(Rest);
schema_results([{error, Reason} | _]) ->
    {error, Reason};
schema_results([{updated, _} | Rest]) ->
    schema_results(Rest);
schema_results([{selected, _, _} | Rest]) ->
    schema_results(Rest);
schema_results([Other | _]) ->
    {error, {unexpected_result, Other}}.
