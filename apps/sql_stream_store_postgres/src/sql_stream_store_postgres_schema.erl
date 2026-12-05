%%%-------------------------------------------------------------------
%% @doc Creates the Postgres schema by running the copied SQL scripts.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_postgres_schema).

-export([create/2, drop/2]).

-include_lib("epgsql/include/epgsql.hrl").

-spec create(pid(), binary()) -> ok.
create(Conn, Schema) when is_binary(Schema) ->
    PrivDir = code:priv_dir(sql_stream_store_postgres),
    {ok, Script} = sql_stream_store_scripts:create_schema(PrivDir, Schema),
    ok = exec(Conn, <<"CREATE SCHEMA IF NOT EXISTS ", Schema/binary>>),
    ok = exec(Conn, Script).

-spec drop(pid(), binary()) -> ok.
drop(Conn, Schema) when is_binary(Schema) ->
    PrivDir = code:priv_dir(sql_stream_store_postgres),
    {ok, Script} = sql_stream_store_scripts:read_script(PrivDir, "DropAll", Schema),
    exec(Conn, Script).

exec(Conn, Sql) ->
    case epgsql:squery(Conn, Sql) of
        ok ->
            ok;
        {ok, _} ->
            ok;
        {ok, _, _} ->
            ok;
        Results when is_list(Results) ->
            case [Error || {error, _} = Error <- Results] of
                [] ->
                    ok;
                [{error, #error{message = Message}} | _] ->
                    error({schema, Message})
            end;
        {error, #error{message = Message}} ->
            error({schema, Message})
    end.
