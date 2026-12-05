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
%%
%% `check/2` scans `GetSchemaVersion` for the name `version`. The name
%% column is UTF-16LE. The values `"3"` and `"0"` are strings.
%% No row named `version` is schema version 1.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_mssql_schema).

-compile({nowarn_deprecated_function, [
    {odbc, sql_query, 3},
    {odbc, param_query, 4}
]}).

-export([create/2, drop_all/2, check/2, grant_read/3, grant_append/3]).

%% V3's first schema version is only the "table exists, no property" path.
-define(FIRST_SCHEMA_VERSION, 1).
-define(CURRENT_SCHEMA_VERSION, 3).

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

%% `GetSchemaVersion` returns `version` / `0` when `Streams` is missing.
%% A row named `version` is parsed. No such row means the table exists
%% and the v1 schema had no extended property.
-spec check(pid(), string() | binary()) ->
    {ok, #{
        current_version := integer(),
        expected_version := integer(),
        match := boolean()
    }} | {error, term()}.
check(Conn, Schema0) ->
    Schema = schema_name(Schema0),
    Sql = sql_stream_store_mssql_scripts:read("GetSchemaVersion", Schema),
    case query(Conn, Sql) of
        {error, Reason} ->
            {error, Reason};
        Result ->
            case first_error(Result) of
                undefined ->
                    check_rows(selected_rows(Result));
                Reason ->
                    {error, Reason}
            end
    end.

%% `sp_addrolemember` with `@rolename` and `@membername`. Adds `db_datareader`.
-spec grant_read(pid(), string() | binary(), string() | binary()) -> ok | {error, term()}.
grant_read(Conn, _Schema, User0) ->
    add_role(Conn, "db_datareader", name(User0)).

%% `EXECUTE` on type `{schema}.NewStreamMessages`, then `db_datawriter`, then read.
%% The type grant is bracketed the way the C# text is. A user with no
%% grants still fails on that type.
-spec grant_append(pid(), string() | binary(), string() | binary()) -> ok | {error, term()}.
grant_append(Conn, Schema0, User0) ->
    Schema = schema_name(Schema0),
    User = name(User0),
    Sql =
        "GRANT EXECUTE ON TYPE::[" ++ Schema ++ "].[NewStreamMessages] TO [" ++ User ++ "]",
    case grant_result(query(Conn, Sql)) of
        ok ->
            case add_role(Conn, "db_datawriter", User) of
                ok ->
                    grant_read(Conn, Schema, User);
                {error, _} = Error ->
                    Error
            end;
        {error, _} = Error ->
            Error
    end.

add_role(Conn, Role, User) ->
    Sql = "EXEC sp_addrolemember @rolename = ?, @membername = ?",
    grant_result(param(Conn, Sql, [nvarchar(Role), nvarchar(User)])).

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

%% No name `version`: current version 1, expected 3, match false.
check_rows(Rows) ->
    case find_version(Rows) of
        undefined ->
            {ok, check_result(?FIRST_SCHEMA_VERSION)};
        Value ->
            case parse_version(Value) of
                {ok, Current} ->
                    {ok, check_result(Current)};
                {error, _} = Error ->
                    Error
            end
    end.

check_result(Current) ->
    #{
        current_version => Current,
        expected_version => ?CURRENT_SCHEMA_VERSION,
        match => Current =:= ?CURRENT_SCHEMA_VERSION
    }.

find_version([]) ->
    undefined;
find_version([Row | Rest]) ->
    case name_value(Row) of
        {Name, Value} ->
            case decoded(Name) of
                "version" ->
                    Value;
                _ ->
                    find_version(Rest)
            end;
        error ->
            find_version(Rest)
    end.

name_value({Name, Value}) ->
    {Name, Value};
name_value([Name, Value]) ->
    {Name, Value};
name_value(Row) when is_tuple(Row), tuple_size(Row) >= 2 ->
    {element(1, Row), element(2, Row)};
name_value(_) ->
    error.

%% The name column is UTF-16LE. `"3"` and `"0"` are strings.
decoded(Value) ->
    string:trim(to_text(Value)).

parse_version(Value) ->
    case string:to_integer(decoded(Value)) of
        {N, []} ->
            {ok, N};
        _ ->
            {error, {bad_schema_version, Value}}
    end.

to_text(Bin) when is_binary(Bin) ->
    case unicode:characters_to_list(Bin, {utf16, little}) of
        List when is_list(List) ->
            List;
        _ ->
            binary_to_list(Bin)
    end;
to_text(List) when is_list(List) ->
    List;
to_text(Other) ->
    lists:flatten(io_lib:format("~p", [Other])).

selected_rows({selected, _, Rows}) ->
    Rows;
selected_rows(List) when is_list(List) ->
    lists:append([Rows || {selected, _, Rows} <- List]);
selected_rows(_) ->
    [].

first_error({error, Reason}) ->
    Reason;
first_error(List) when is_list(List) ->
    case [Reason || {error, Reason} <- List] of
        [Reason | _] ->
            Reason;
        [] ->
            undefined
    end;
first_error(_) ->
    undefined.

name(User) when is_binary(User) ->
    binary_to_list(User);
name(User) when is_list(User) ->
    User.

nvarchar(String) ->
    Utf16 = unicode:characters_to_binary(String, utf8, {utf16, little}),
    {{sql_wlongvarchar, max(1, byte_size(Utf16) div 2)}, [Utf16]}.

param(Conn, Sql, Params) ->
    odbc:param_query(Conn, Sql, Params, sql_stream_store_mssql_container:command_timeout()).

%% ADO.NET does not fail the command on SQLSTATE 01000. `sp_addrolemember`
%% can surface an informational message. That is not a failed grant.
grant_result({error, {"01000", _, _}}) ->
    ok;
grant_result({error, Reason}) ->
    {error, Reason};
grant_result({updated, _}) ->
    ok;
grant_result({selected, _, _}) ->
    ok;
grant_result(List) when is_list(List) ->
    grant_results(List);
grant_result(Other) ->
    {error, {unexpected_result, Other}}.

grant_results([]) ->
    ok;
grant_results([Item | Rest]) ->
    case grant_result(Item) of
        ok ->
            grant_results(Rest);
        {error, _} = Error ->
            Error
    end.
