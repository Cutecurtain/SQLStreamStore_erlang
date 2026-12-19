%%%-------------------------------------------------------------------
%% @doc Polling stream-store notifier.
%%
%% Matches `PollingStreamStoreNotifier`. Polls `read_head_position` and
%% tells subscribers when the head advances. Not LISTEN/NOTIFY.
%% The first poll is immediate. A poll that sees a new head does not
%% delay; an unchanged head waits `Interval` milliseconds.
%% A subscribe registers the pid and sends `store_appended`. That
%% latch covers a head already stored. The quiet wait keeps its
%% deadline. Subscribe and DOWN do not start a new interval.
%%
%% A supervised `gen_server`. `stop/1` asks it to exit. The pool is
%% `temporary`, so that exit removes the child and does not restart it.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_notifier).

-behaviour(gen_server).

-export([start/2, start_link/2, stop/1]).
-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2]).

-spec start(sql_stream_store:store(), pos_integer()) -> pid().
start(Store, Interval) when is_integer(Interval), Interval > 0 ->
    {ok, _} = application:ensure_all_started(sql_stream_store_common),
    {ok, Pid} = supervisor:start_child(sql_stream_store_notifier_sup, [Store, Interval]),
    Pid.

-spec start_link(sql_stream_store:store(), pos_integer()) -> {ok, pid()} | {error, term()}.
start_link(Store, Interval) when is_integer(Interval), Interval > 0 ->
    gen_server:start_link(?MODULE, {Store, Interval}, []).

%% A dead pid is `ok`. Does not wait: the poller may be blocked in a
%% store call that is queued behind the caller.
-spec stop(pid() | undefined) -> ok.
stop(undefined) ->
    ok;
stop(Pid) when is_pid(Pid) ->
    Pid ! stop,
    ok.

init({Store, Interval}) ->
    {ok, #{
        store => Store,
        interval => Interval,
        prev => -1,
        subs => [],
        phase => poll
    }, 0}.

handle_call(_Request, _From, State) ->
    {reply, {error, badarg}, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

%% `after 0` on the old loop: a waiting message is handled before the
%% next poll. Timeout 0 is that poll.
handle_info(timeout, #{phase := poll} = State) ->
    case poll(State) of
        stop ->
            {stop, normal, State};
        {changed, State1} ->
            {noreply, State1#{phase => poll}, 0};
        {unchanged, State1} ->
            Deadline = erlang:monotonic_time(millisecond) + maps:get(interval, State1),
            {noreply, State1#{phase => wait, deadline => Deadline}, remaining(Deadline)}
    end;
handle_info(timeout, #{phase := wait, deadline := Deadline} = State) ->
    case remaining(Deadline) of
        0 ->
            {noreply, State#{phase => poll}, 0};
        Left ->
            {noreply, State, Left}
    end;
handle_info(stop, State) ->
    {stop, normal, State};
handle_info(Message, #{phase := wait, deadline := Deadline} = State) ->
    {noreply, handle(Message, State), remaining(Deadline)};
handle_info(Message, State) ->
    {noreply, handle(Message, State), 0}.

terminate(_Reason, _State) ->
    ok.

remaining(Deadline) ->
    case Deadline - erlang:monotonic_time(millisecond) of
        Left when Left > 0 ->
            Left;
        _ ->
            0
    end.

handle({subscribe, Pid}, #{subs := Subs} = State) ->
    Ref = monitor(process, Pid),
    %% Latch. The poll may already have stored this head, or the
    %% worker may still be in its first pull. `flush_appended/0`
    %% collapses a second copy. One extra end page is not a second
    %% delivery.
    Pid ! store_appended,
    State#{subs => [{Pid, Ref} | lists:keydelete(Pid, 1, Subs)]};
handle({'DOWN', _Ref, process, Pid, _Reason}, #{subs := Subs} = State) ->
    State#{subs => lists:keydelete(Pid, 1, Subs)};
handle(_Other, State) ->
    State.

poll(#{store := Store, prev := Prev, subs := Subs} = State) ->
    case read_head(Store, Prev) of
        disposed ->
            stop;
        Head when Head > Prev ->
            notify(Subs),
            {changed, State#{prev => Head}};
        _Head ->
            {unchanged, State}
    end.

read_head(Store, Prev) ->
    try sql_stream_store:read_head_position(Store) of
        {ok, Head} when is_integer(Head) ->
            Head;
        {error, disposed} ->
            disposed;
        {error, Reason} ->
            log_poll_error(Prev, Reason),
            Prev
    catch
        Class:Reason:Stack ->
            log_poll_error(Prev, {Class, Reason, Stack}),
            Prev
    end.

notify(Subs) ->
    lists:foreach(fun({Pid, _Ref}) -> Pid ! store_appended end, Subs).

log_poll_error(Prev, Reason) ->
    logger:error(
        "Exception occurred polling stream store for messages. HeadPosition: ~p Reason: ~p",
        [Prev, Reason]
    ).
