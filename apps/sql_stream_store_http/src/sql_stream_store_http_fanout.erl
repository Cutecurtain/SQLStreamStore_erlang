%%%-------------------------------------------------------------------
%% @doc Fanout in front of the polling notifier.
%%
%% Workers subscribe here, not to the poller. A subscribe kicks the
%% worker once. Later `store_appended` messages are forwarded. `stop`
%% stops the poller and exits. This process is not the store module:
%% a purge of `sql_stream_store_http_store` must not find it.
%%
%% Supervised `gen_server`. Restart is `temporary`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_http_fanout).

-behaviour(gen_server).

-export([start/1, start_link/1, stop/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-spec start(pid()) -> pid().
start(Real) when is_pid(Real) ->
    {ok, _} = application:ensure_all_started(sql_stream_store_http),
    {ok, Pid} = supervisor:start_child(sql_stream_store_http_fanout_sup, [Real]),
    Pid.

-spec start_link(pid()) -> {ok, pid()} | {error, term()}.
start_link(Real) when is_pid(Real) ->
    gen_server:start_link(?MODULE, Real, []).

%% Does not wait. The caller may be inside the store's `handle_call`.
-spec stop(pid() | undefined) -> ok.
stop(undefined) ->
    ok;
stop(Pid) when is_pid(Pid) ->
    Pid ! stop,
    ok.

init(Real) ->
    {ok, #{real => Real, subs => []}}.

handle_call(_Request, _From, State) ->
    {reply, {error, badarg}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(stop, #{real := Real} = State) ->
    sql_stream_store_notifier:stop(Real),
    {stop, normal, State};
handle_info({subscribe, Pid}, #{subs := Subs} = State) when is_pid(Pid) ->
    Ref = monitor(process, Pid),
    %% Kick now. The worker has not read yet, or it is in that
    %% read. The kick is waiting when it parks.
    Pid ! store_appended,
    {noreply, State#{subs => [{Pid, Ref} | lists:keydelete(Pid, 1, Subs)]}};
handle_info(store_appended, #{subs := Subs} = State) ->
    lists:foreach(fun({Pid, _Ref}) -> Pid ! store_appended end, Subs),
    {noreply, State};
handle_info({'DOWN', _Ref, process, Pid, _Reason}, #{subs := Subs} = State) ->
    {noreply, State#{subs => lists:keydelete(Pid, 1, Subs)}};
handle_info(_Other, State) ->
    {noreply, State}.

terminate(_Reason, _State) ->
    ok.
