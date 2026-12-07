%%%-------------------------------------------------------------------
%% @doc One new in-memory store, one HAL listener, one prefix stripper,
%% and one client per testcase. Do not share a store across tests.
%%
%% Start order: store, listener on port 0 with canonical URLs on,
%% stripper, client. Stop order: client, stripper, listener, store.
%% Dispose of an already-disposed store must not fail the teardown.
%% Disposing the client does not dispose the store.
%%
%% The base address is `http://127.0.0.1:{stripper}/{guid}/` or the
%% two-segment form. Always a trailing slash. The client only knows
%% the stripper.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_http_fixture).

-export([
    start/0,
    start/1,
    stop/1,
    store/1,
    in_memory/1,
    prefix/1,
    base_address/1,
    stripper_log/1,
    stripper_count/1,
    disable_deletion_tracking/0,
    set_disable_deletion_tracking/1
]).

-spec start() -> {ok, map()} | {error, term()}.
start() ->
    %% Random 1 or 2 segments, and a client. The slash-id quirk passes
    %% a two-segment prefix. The no-slash quirk passes `client => false`.
    start(#{}).

%% `prefix` replaces the random prefix for that start only. `client`
%% false starts the store, listener, and stripper and does not start
%% a client. Omit both for the default used by the other suites.
-spec start(map()) -> {ok, map()} | {error, term()}.
start(Opts) when is_map(Opts) ->
    Clock = ets:new(sql_stream_store_http_clock, [set, public]),
    ets:insert(Clock, {utc_now, fun() -> erlang:system_time(microsecond) end}),
    GetUtcNow = fun() ->
        [{utc_now, Fun}] = ets:lookup(Clock, utc_now),
        Fun()
    end,
    SetUtcNow = fun(Fun) when is_function(Fun, 0) ->
        true = ets:insert(Clock, {utc_now, Fun}),
        ok
    end,
    case sql_stream_store_in_memory_store:start(#{get_utc_now => GetUtcNow}) of
        {ok, StorePid} ->
            start_listener(StorePid, Clock, GetUtcNow, SetUtcNow, Opts);
        {error, Reason} ->
            _ = delete_clock(Clock),
            {error, Reason}
    end.

start_listener(StorePid, Clock, GetUtcNow, SetUtcNow, Opts) ->
    InMemory = sql_stream_store:store(sql_stream_store_in_memory_store, StorePid),
    %% `#{}` keeps canonical URLs on and binds port 0.
    case sql_stream_store_hal:start_link(InMemory, #{}) of
        {ok, Listener} ->
            start_stripper(InMemory, Listener, Clock, GetUtcNow, SetUtcNow, Opts);
        {error, Reason} ->
            _ = dispose_store(InMemory),
            _ = delete_clock(Clock),
            {error, Reason}
    end.

start_stripper(InMemory, Listener, Clock, GetUtcNow, SetUtcNow, Opts) ->
    HalPort = sql_stream_store_hal:port(Listener),
    case stripper_start(HalPort, Opts) of
        {ok, Stripper} ->
            case maps:get(client, Opts, true) of
                true ->
                    start_client(InMemory, Listener, Stripper, Clock, GetUtcNow, SetUtcNow);
                false ->
                    {ok, no_client(InMemory, Listener, Stripper, Clock, GetUtcNow, SetUtcNow)}
            end;
        {error, Reason} ->
            _ = stop_listener(Listener),
            _ = dispose_store(InMemory),
            _ = delete_clock(Clock),
            {error, Reason}
    end.

%% Default is the random 1-or-2 prefix. A supplied prefix is that
%% case only. Do not change the default to always two segments.
stripper_start(HalPort, Opts) ->
    case maps:find(prefix, Opts) of
        {ok, Prefix} when is_binary(Prefix) ->
            sql_stream_store_http_stripper:start_link(HalPort, Prefix);
        error ->
            sql_stream_store_http_stripper:start_link(HalPort)
    end.

%% Store, listener, and stripper. No client, so a later `start_link`
%% is the first socket. `stop/1` still disposes the store.
no_client(InMemory, Listener, Stripper, Clock, GetUtcNow, SetUtcNow) ->
    #{
        fixture => sql_stream_store_http_fixture,
        in_memory => InMemory,
        get_utc_now => GetUtcNow,
        set_utc_now => SetUtcNow,
        min_position => 0,
        max_subscription_count => 500,
        set_disable_deletion_tracking => fun(Value) ->
            set_disable_deletion_tracking(Value)
        end,
        listener => Listener,
        stripper => Stripper,
        prefix => sql_stream_store_http_stripper:prefix(Stripper),
        clock => Clock
    }.

start_client(InMemory, Listener, Stripper, Clock, GetUtcNow, SetUtcNow) ->
    Port = sql_stream_store_http_stripper:port(Stripper),
    Prefix = sql_stream_store_http_stripper:prefix(Stripper),
    Base = iolist_to_binary([
        <<"http://127.0.0.1:">>,
        integer_to_binary(Port),
        Prefix,
        <<"/">>
    ]),
    case sql_stream_store_http_store:start_link(#{
        base_address => Base,
        get_utc_now => GetUtcNow,
        log_name => <<"sql_stream_store_http">>
    }) of
        {ok, Client} ->
            {ok, #{
                fixture => sql_stream_store_http_fixture,
                store => sql_stream_store:store(sql_stream_store_http_store, Client),
                in_memory => InMemory,
                get_utc_now => GetUtcNow,
                set_utc_now => SetUtcNow,
                min_position => 0,
                max_subscription_count => 500,
                set_disable_deletion_tracking => fun(Value) ->
                    set_disable_deletion_tracking(Value)
                end,
                listener => Listener,
                stripper => Stripper,
                client => Client,
                base_address => Base,
                prefix => Prefix,
                clock => Clock
            }};
        {error, Reason} ->
            _ = sql_stream_store_http_stripper:stop(Stripper),
            _ = stop_listener(Listener),
            _ = dispose_store(InMemory),
            _ = delete_clock(Clock),
            {error, Reason}
    end.

%% Client, stripper, listener, store. A second dispose of the store,
%% including one the case already did, is ok.
-spec stop(map()) -> ok.
stop(#{fixture := sql_stream_store_http_fixture} = Fixture) ->
    _ = dispose_client(maps:get(store, Fixture, undefined)),
    _ = stop_stripper(maps:get(stripper, Fixture, undefined)),
    _ = stop_listener(maps:get(listener, Fixture, undefined)),
    _ = dispose_store(maps:get(in_memory, Fixture, undefined)),
    _ = delete_clock(maps:get(clock, Fixture, undefined)),
    ok;
stop(_) ->
    ok.

-spec store(map()) -> sql_stream_store:store().
store(#{store := Store}) ->
    Store.

-spec in_memory(map()) -> sql_stream_store:store().
in_memory(#{in_memory := Store}) ->
    Store.

-spec prefix(map()) -> binary().
prefix(#{prefix := Prefix}) ->
    Prefix.

-spec base_address(map()) -> binary().
base_address(#{base_address := Base}) ->
    Base.

-spec stripper_log(map()) -> [{binary(), binary()}].
stripper_log(#{stripper := Stripper}) ->
    sql_stream_store_http_stripper:log(Stripper).

-spec stripper_count(map()) -> non_neg_integer().
stripper_count(#{stripper := Stripper}) ->
    sql_stream_store_http_stripper:count(Stripper).

%% Getter. Always raises. There is no flag to read.
-spec disable_deletion_tracking() -> no_return().
disable_deletion_tracking() ->
    error(not_supported).

%% Setter. Always raises. Do not no-op.
-spec set_disable_deletion_tracking(term()) -> no_return().
set_disable_deletion_tracking(_Value) ->
    error(not_supported).

dispose_client(undefined) ->
    ok;
dispose_client({store, _, Pid} = Store) when is_pid(Pid) ->
    try sql_stream_store:dispose(Store) of
        ok ->
            ok
    catch
        _:_ ->
            ok
    end;
dispose_client(_) ->
    ok.

dispose_store(undefined) ->
    ok;
dispose_store({store, _, Pid} = Store) when is_pid(Pid) ->
    try sql_stream_store:dispose(Store) of
        ok ->
            ok
    catch
        _:_ ->
            ok
    end;
dispose_store(_) ->
    ok.

stop_stripper(undefined) ->
    ok;
stop_stripper(Pid) when is_pid(Pid) ->
    sql_stream_store_http_stripper:stop(Pid).

stop_listener(undefined) ->
    ok;
stop_listener(Pid) when is_pid(Pid) ->
    case is_process_alive(Pid) of
        true ->
            _ = sql_stream_store_hal:stop(Pid),
            ok;
        false ->
            ok
    end.

delete_clock(undefined) ->
    ok;
delete_clock(Clock) ->
    try ets:delete(Clock) catch _:_ -> ok end,
    ok.
