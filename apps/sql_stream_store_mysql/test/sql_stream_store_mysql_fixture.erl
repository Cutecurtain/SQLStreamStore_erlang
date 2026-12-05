%%%-------------------------------------------------------------------
%% @doc MySQL test fixture for phase 0.
%%
%% Starts the shared container, creates one database, and returns the
%% connection. Schema install and the store come later. No store logic.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_mysql_fixture).

-export([start/0, stop/1]).

-spec start() -> {ok, map()} | {error, term()}.
start() ->
    case sql_stream_store_mysql_container:ensure_started() of
        ok ->
            Database = sql_stream_store_mysql_container:create_database(),
            case sql_stream_store_mysql_container:connect(Database) of
                {ok, Conn} ->
                    {ok, #{
                        fixture => sql_stream_store_mysql_fixture,
                        connection => Conn,
                        database => Database
                    }};
                {error, Reason} ->
                    _ = sql_stream_store_mysql_container:drop_database(Database),
                    {error, Reason}
            end;
        {error, _} = Error ->
            Error
    end.

-spec stop(map()) -> ok.
stop(#{connection := Conn, database := Database}) ->
    stop_connection(Conn),
    sql_stream_store_mysql_container:drop_database(Database).

stop_connection(Conn) ->
    try mysql:stop(Conn) of
        ok ->
            ok
    catch
        _:_ ->
            ok
    end.
