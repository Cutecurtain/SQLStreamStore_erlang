%%%-------------------------------------------------------------------
%% @doc In-memory test fixture.
%%
%% One new store process per `start/0`. No container, no file, no
%% schema, no connection. The clock fun is read on each operation, so
%% `set_utc_now` is visible after the store starts.
%%
%% Deletion tracking is not supported. The getter and the setter raise.
%% Do not put a boolean flag on the map. A setter that returns would
%% hide a suite wired up by mistake.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_in_memory_fixture).

-export([start/0, stop/1, disable_deletion_tracking/0, set_disable_deletion_tracking/1]).

-spec start() -> {ok, map()} | {error, term()}.
start() ->
    Clock = ets:new(sql_stream_store_in_memory_clock, [set, public]),
    ets:insert(Clock, {utc_now, fun() -> erlang:system_time(microsecond) end}),
    GetUtcNow = fun() ->
        [{utc_now, Fun}] = ets:lookup(Clock, utc_now),
        Fun()
    end,
    case sql_stream_store_in_memory_store:start(#{get_utc_now => GetUtcNow}) of
        {ok, Pid} ->
            {ok, #{
                fixture => sql_stream_store_in_memory_fixture,
                store => sql_stream_store:store(sql_stream_store_in_memory_store, Pid),
                get_utc_now => GetUtcNow,
                set_utc_now => fun(Fun) when is_function(Fun, 0) ->
                    true = ets:insert(Clock, {utc_now, Fun}),
                    ok
                end,
                min_position => 0,
                max_subscription_count => 500,
                set_disable_deletion_tracking => fun(Value) ->
                    set_disable_deletion_tracking(Value)
                end,
                clock => Clock
            }};
        {error, Reason} ->
            _ = delete_clock(#{clock => Clock}),
            {error, Reason}
    end.

%% Getter. Always raises. There is no flag to read.
-spec disable_deletion_tracking() -> no_return().
disable_deletion_tracking() ->
    error(not_supported).

%% Setter. Always raises. Do not no-op.
-spec set_disable_deletion_tracking(boolean()) -> no_return().
set_disable_deletion_tracking(_Value) ->
    error(not_supported).

%% Dispose if the process is alive. Already disposed, and a dead
%% process, are both `ok`. There is no file to delete.
-spec stop(map()) -> ok.
stop(#{fixture := sql_stream_store_in_memory_fixture} = Fixture) ->
    _ = dispose_store(maps:get(store, Fixture, undefined)),
    _ = delete_clock(Fixture),
    ok;
stop(_) ->
    ok.

dispose_store({store, _, Pid}) when is_pid(Pid) ->
    try sql_stream_store_in_memory_store:dispose(Pid) catch _:_ -> ok end;
dispose_store(_) ->
    ok.

delete_clock(#{clock := Clock}) ->
    try ets:delete(Clock) catch _:_ -> ok end,
    ok;
delete_clock(_) ->
    ok.
