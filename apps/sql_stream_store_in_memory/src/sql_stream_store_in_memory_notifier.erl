%%%-------------------------------------------------------------------
%% @doc Push notifier for the in-memory store.
%%
%% Matches the `InMemoryStreamStore` constructor's `_onStreamAppended`.
%% Subscribers send `{subscribe, self()}` and receive the atom
%% `store_appended`. A subscribe sends that atom as well. A deliver
%% that already ran is not replayed otherwise. This process does not
%% poll, does not read the head, and does not call the store. It is
%% not `sql_stream_store_notifier`.
%%
%% Coalesce: if a delivery is already scheduled, the new signal is
%% dropped. Otherwise the flag is set and delivery is scheduled.
%% Delivery sends `store_appended`, then clears the flag. The schedule
%% is a message to this process, so `AppendEvents` does not wait for
%% subscribers.
%%
%% A supervised `gen_server`, child of the in-memory supervisor.
%% `stop/1` asks it to exit. Restart is `temporary`.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_in_memory_notifier).

-behaviour(gen_server).

-export([start/0, start_link/0, stop/1, signal/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-spec start() -> pid().
start() ->
    {ok, _} = application:ensure_all_started(sql_stream_store_in_memory),
    {ok, Pid} = supervisor:start_child(sql_stream_store_in_memory_notifier_sup, []),
    Pid.

-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    gen_server:start_link(?MODULE, [], []).

%% A dead pid is `ok`. The message is discarded.
-spec stop(pid() | undefined) -> ok.
stop(undefined) ->
    ok;
stop(Pid) when is_pid(Pid) ->
    Pid ! stop,
    ok.

%% No notifier yet is `ok`. Does not wait for delivery.
-spec signal(pid() | undefined) -> ok.
signal(undefined) ->
    ok;
signal(Pid) when is_pid(Pid) ->
    Pid ! signal,
    ok.

init([]) ->
    {ok, #{subs => [], signalling => false}}.

handle_call(_Request, _From, State) ->
    {reply, {error, badarg}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(stop, State) ->
    {stop, normal, State};
handle_info(signal, State) ->
    {noreply, on_signal(State)};
handle_info(deliver, State) ->
    {noreply, on_deliver(State)};
handle_info(Message, State) ->
    {noreply, handle(Message, State)}.

terminate(_Reason, _State) ->
    ok.

%% Flag already set: drop. Otherwise schedule, then return. Do not
%% send `store_appended` here. That would clear the flag before a
%% queued signal could be dropped.
on_signal(#{signalling := true} = State) ->
    State;
on_signal(State) ->
    self() ! deliver,
    State#{signalling => true}.

%% Send, then clear. A deliver that arrives with the flag clear is
%% stale and is ignored.
on_deliver(#{signalling := false} = State) ->
    State;
on_deliver(#{subs := Subs} = State) ->
    notify(Subs),
    State#{signalling => false}.

handle({subscribe, Pid}, #{subs := Subs} = State) when is_pid(Pid) ->
    Subs1 = drop_sub(Pid, Subs),
    Ref = monitor(process, Pid),
    %% A deliver that already ran is not replayed. Kick now. Do not
    %% poll. Do not call the store.
    Pid ! store_appended,
    State#{subs => [{Pid, Ref} | Subs1]};
handle({'DOWN', _Ref, process, Pid, _Reason}, #{subs := Subs} = State) ->
    State#{subs => drop_sub(Pid, Subs)};
handle(_Other, State) ->
    State.

drop_sub(Pid, Subs) ->
    case lists:keytake(Pid, 1, Subs) of
        {value, {Pid, Ref}, Rest} ->
            _ = demonitor(Ref, [flush]),
            Rest;
        false ->
            Subs
    end.

notify(Subs) ->
    lists:foreach(fun({Pid, _Ref}) -> Pid ! store_appended end, Subs).
