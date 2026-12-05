%%%-------------------------------------------------------------------
%% @doc Polling stream-store notifier.
%%
%% Matches `PollingStreamStoreNotifier`. Polls `read_head_position` and
%% tells subscribers when the head advances. Not LISTEN/NOTIFY.
%% The first poll is immediate. A poll that sees a new head does not
%% delay; an unchanged head waits `Interval` milliseconds.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_notifier).

-export([start/2, stop/1]).

-spec start(sql_stream_store:store(), pos_integer()) -> pid().
start(Store, Interval) when is_integer(Interval), Interval > 0 ->
    spawn(fun() ->
        loop(#{
            store => Store,
            interval => Interval,
            prev => -1,
            subs => []
        })
    end).

-spec stop(pid() | undefined) -> ok.
stop(undefined) ->
    ok;
stop(Pid) when is_pid(Pid) ->
    Pid ! stop,
    ok.

loop(State) ->
    receive
        stop ->
            ok;
        Message ->
            loop(handle(Message, State))
    after 0 ->
        case poll(State) of
            stop ->
                ok;
            {changed, State1} ->
                loop(State1);
            {unchanged, State1} ->
                wait(State1)
        end
    end.

wait(#{interval := Interval} = State) ->
    receive
        stop ->
            ok;
        Message ->
            wait(handle(Message, State))
    after Interval ->
        loop(State)
    end.

handle({subscribe, Pid}, #{subs := Subs} = State) ->
    Ref = monitor(process, Pid),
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
