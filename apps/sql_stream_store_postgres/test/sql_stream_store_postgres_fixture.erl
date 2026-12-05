%%%-------------------------------------------------------------------
%% @doc Postgres test fixture.
%%
%% Starts the shared container, creates one database, installs the schema,
%% and returns a store handle. Matches `PostgresStreamStoreFixture` values:
%% deletion tracking on, scavenge synchronous, min position 0.
%%
%% `get_utc_now` reads a shared fun, the same way `DisableDeletionTracking`
%% reads a shared atomics ref. Tests replace the fun after the store starts.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_postgres_fixture).

-export([start/0, stop/1]).

-spec start() -> {ok, map()} | {error, term()}.
start() ->
    case sql_stream_store_postgres_container:ensure_started() of
        ok ->
            Database = sql_stream_store_postgres_container:create_database(),
            case sql_stream_store_postgres_container:connect(Database) of
                {ok, Conn} ->
                    try
                        ok = sql_stream_store_postgres_schema:create(Conn, <<"dbo">>),
                        Connect = fun() ->
                            sql_stream_store_postgres_container:connect(Database)
                        end,
                        Tracking = atomics:new(1, [{signed, true}]),
                        atomics:put(Tracking, 1, 0),
                        Clock = ets:new(sql_stream_store_clock, [set, public]),
                        ets:insert(Clock, {utc_now, fun() -> erlang:system_time(microsecond) end}),
                        GetUtcNow = fun() ->
                            [{utc_now, Fun}] = ets:lookup(Clock, utc_now),
                            Fun()
                        end,
                        {ok, Pid} = sql_stream_store_postgres_store:start(#{
                            connect => Connect,
                            schema => <<"dbo">>,
                            get_utc_now => GetUtcNow,
                            disable_deletion_tracking => Tracking,
                            scavenge_asynchronously => false
                        }),
                        {ok, #{
                            store => sql_stream_store:store(sql_stream_store_postgres_store, Pid),
                            connection => Conn,
                            database => Database,
                            schema => <<"dbo">>,
                            get_utc_now => GetUtcNow,
                            set_utc_now => fun(Fun) when is_function(Fun, 0) ->
                                true = ets:insert(Clock, {utc_now, Fun}),
                                ok
                            end,
                            min_position => 0,
                            max_subscription_count => 100,
                            disable_deletion_tracking => false,
                            set_disable_deletion_tracking => fun(true) ->
                                    atomics:put(Tracking, 1, 1);
                                (false) ->
                                    atomics:put(Tracking, 1, 0)
                            end,
                            scavenge_asynchronously => false
                        }}
                    catch
                        Class:Reason:Stack ->
                            _ = epgsql:close(Conn),
                            _ = sql_stream_store_postgres_container:drop_database(Database),
                            {error, {Class, Reason, Stack}}
                    end;
                {error, Reason} ->
                    _ = sql_stream_store_postgres_container:drop_database(Database),
                    {error, Reason}
            end;
        {error, _} = Error ->
            Error
    end.

-spec stop(map()) -> ok.
stop(#{store := {store, _, Pid}, connection := Conn, database := Database}) ->
    _ = sql_stream_store_postgres_store:dispose(Pid),
    _ = epgsql:close(Conn),
    sql_stream_store_postgres_container:drop_database(Database).
