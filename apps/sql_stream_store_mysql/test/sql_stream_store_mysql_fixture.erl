%%%-------------------------------------------------------------------
%% @doc MySQL test fixture.
%%
%% Starts the shared container, creates one database, installs the schema,
%% and returns a store handle. Matches `MySqlStreamStoreFixture`: deletion
%% tracking on (`DisableDeletionTracking` false), append deadlock retries
%% 25, min position 0, max subscription count 500, injectable clock.
%%
%% `get_utc_now` reads a shared fun so tests can replace the clock after
%% the store starts.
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
                    try
                        ok = sql_stream_store_mysql_schema:create(Conn),
                        Connect = fun() ->
                            mysql:start_link(store_opts(Database))
                        end,
                        Tracking = atomics:new(1, [{signed, true}]),
                        atomics:put(Tracking, 1, 0),
                        Clock = ets:new(sql_stream_store_clock, [set, public]),
                        ets:insert(Clock, {utc_now, fun() -> erlang:system_time(microsecond) end}),
                        GetUtcNow = fun() ->
                            [{utc_now, Fun}] = ets:lookup(Clock, utc_now),
                            Fun()
                        end,
                        {ok, Pid} = sql_stream_store_mysql_store:start(#{
                            connect => Connect,
                            get_utc_now => GetUtcNow,
                            disable_deletion_tracking => Tracking,
                            append_deadlock_retry_attempts => 25
                        }),
                        {ok, #{
                            fixture => sql_stream_store_mysql_fixture,
                            store => sql_stream_store:store(sql_stream_store_mysql_store, Pid),
                            connection => Conn,
                            database => Database,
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
                            append_deadlock_retry_attempts => 25
                        }}
                    catch
                        Class:Reason:Stack ->
                            _ = stop_connection(Conn),
                            _ = sql_stream_store_mysql_container:drop_database(Database),
                            {error, {Class, Reason, Stack}}
                    end;
                {error, Reason} ->
                    _ = sql_stream_store_mysql_container:drop_database(Database),
                    {error, Reason}
            end;
        {error, _} = Error ->
            Error
    end.

-spec stop(map()) -> ok.
stop(#{connection := Conn, database := Database} = Fixture) ->
    dispose_store(maps:get(store, Fixture, undefined)),
    stop_connection(Conn),
    sql_stream_store_mysql_container:drop_database(Database).

store_opts(Database) ->
    lists:keystore(
        query_timeout,
        1,
        sql_stream_store_mysql_container:connection_opts(Database),
        {query_timeout, 120000}
    ).

dispose_store({store, _, Pid}) ->
    try sql_stream_store_mysql_store:dispose(Pid) of
        ok ->
            ok
    catch
        _:_ ->
            ok
    end;
dispose_store(_) ->
    ok.

stop_connection(Conn) ->
    try mysql:stop(Conn) of
        ok ->
            ok
    catch
        _:_ ->
            ok
    end.
