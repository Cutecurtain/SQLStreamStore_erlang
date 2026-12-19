%%%-------------------------------------------------------------------
%% @doc HAL listener public API.
%%
%% `start/2` starts an empty supervisor. It does not bind a port, and
%% it does not start `sql_stream_store_notifier`. `rebar3 shell` must
%% not listen. `start_link/2` binds. Tests call it.
%%
%% `stop/1` on a listener pid closes that listener. It does not dispose
%% the store. The application callback passes a non-pid state.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal).

-behaviour(application).

-export([start/2, stop/1]).
-export([start_link/2, port/1]).

-spec start(application:start_type(), term()) -> {ok, pid()} | {error, term()}.
start(_StartType, _StartArgs) ->
    sql_stream_store_hal_sup:start_link().

%% Listener pid: close the listener. Anything else is the application
%% callback state (`[]` when `start/2` returns `{ok, Pid}`).
-spec stop(pid() | term()) -> ok | {error, term()}.
stop(Pid) when is_pid(Pid) ->
    sql_stream_store_hal_listener:stop(Pid);
stop(_State) ->
    ok.

-spec start_link(sql_stream_store:store(), map()) -> {ok, pid()} | {error, term()}.
start_link({store, Module, _State} = Store, Options) when is_atom(Module), is_map(Options) ->
    sql_stream_store_lifecycle:start_linked(
        sql_stream_store_hal,
        sql_stream_store_hal_listener_sup,
        [Store, Options]
    ).

-spec port(pid()) -> inet:port_number().
port(Pid) when is_pid(Pid) ->
    sql_stream_store_hal_listener:port(Pid).
