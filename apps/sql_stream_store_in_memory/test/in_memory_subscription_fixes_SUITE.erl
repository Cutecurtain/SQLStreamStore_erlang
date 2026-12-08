-module(in_memory_subscription_fixes_SUITE).

%% Phase 0 subscription fixes. Not an acceptance wrapper. In-memory
%% only: no Docker, no SQL. The poller is started here, not by the
%% store.

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, groups/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    subscribe_to_all_from_end_skips_position_0/1,
    empty_store_subscribe_to_all_from_end_delivers_next/1,
    polling_notifier_kicks_after_head_stored/1,
    in_memory_notifier_kicks_after_deliver/1,
    subscribe_during_quiet_wait_does_not_reset_interval/1
]).

suite() ->
    [{timetrap, {minutes, 1}}].

all() ->
    [{group, subscription_fixes}].

groups() ->
    [{subscription_fixes, [sequence], [
        subscribe_to_all_from_end_skips_position_0,
        empty_store_subscribe_to_all_from_end_delivers_next,
        polling_notifier_kicks_after_head_stored,
        in_memory_notifier_kicks_after_deliver,
        subscribe_during_quiet_wait_does_not_reset_interval
    ]}].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

%% A notifier started by a case is stopped in that case. This only
%% drops a trace pattern a killed case may have left, then the store.
end_per_testcase(_Case, Config) ->
    try erlang:trace_pattern({sql_stream_store, read_head_position, 1}, false, [])
    catch
        _:_ ->
            ok
    end,
    ok = sql_stream_store_in_memory_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

%% One message is head 0. From end, next is 1. The callback does not
%% see that message. A later append is delivered once, so a timeout
%% is not a dead worker.
subscribe_to_all_from_end_skips_position_0(Config) ->
    Store = store(Config),
    [First] = sql_stream_store_acceptance:messages([1]),
    {ok, _} = append(Store, <<"stream">>, ?EXPECTED_VERSION_NO_STREAM, [First]),
    Parent = self(),
    {ok, Sub} = subscribe_all(Store, Parent),
    try
        ok = sql_stream_store:await_started(Sub),
        timeout = recv_msg(300),
        [Second] = sql_stream_store_acceptance:messages([2]),
        {ok, _} = append(Store, <<"stream">>, ?EXPECTED_VERSION_ANY, [Second]),
        {msg, Got} = recv_msg(2000),
        SecondId = Second#new_stream_message.message_id,
        SecondId = Got#stream_message.message_id,
        1 = Got#stream_message.position,
        timeout = recv_msg(200)
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

%% Empty is head -1. From end, next is 0. The next append is delivered.
empty_store_subscribe_to_all_from_end_delivers_next(Config) ->
    Store = store(Config),
    {ok, -1} = sql_stream_store:read_head_position(Store),
    Parent = self(),
    {ok, Sub} = subscribe_all(Store, Parent),
    try
        ok = sql_stream_store:await_started(Sub),
        [Next] = sql_stream_store_acceptance:messages([1]),
        {ok, _} = append(Store, <<"stream">>, ?EXPECTED_VERSION_NO_STREAM, [Next]),
        {msg, Got} = recv_msg(2000),
        NextId = Next#new_stream_message.message_id,
        NextId = Got#stream_message.message_id,
        0 = Got#stream_message.position,
        0 = Got#stream_message.stream_version,
        timeout = recv_msg(200)
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

%% Append while nobody is subscribed. The poll that sees the new head
%% notifies an empty list and stores it. Subscribe after that return.
%% The kick is the only `store_appended`. A later poll does not send
%% one, and there is no second append.
polling_notifier_kicks_after_head_stored(Config) ->
    Store = store(Config),
    Interval = 80,
    Notifier = sql_stream_store_notifier:start(Store, Interval),
    try
        ok = trace_head(Notifier),
        [Message] = sql_stream_store_acceptance:messages([1]),
        {ok, #append_result{current_position = Head}} =
            append(Store, <<"stream">>, ?EXPECTED_VERSION_NO_STREAM, [Message]),
        true = Head >= 0,
        ok = await_polled_head(Notifier, Head, 1000),
        Notifier ! {subscribe, self()},
        store_appended = recv_appended(1000)
    after
        untrace(Notifier),
        sql_stream_store_notifier:stop(Notifier)
    end.

%% Signal, let deliver run against an empty subscriber list, then
%% subscribe. The new pid is kicked. Waiting until the mailbox is
%% empty is the proof deliver already ran: `signal` is queued before
%% `signal/1` returns, and `deliver` is queued before the next receive.
in_memory_notifier_kicks_after_deliver(_Config) ->
    Notifier = sql_stream_store_in_memory_notifier:start(),
    try
        ok = sql_stream_store_in_memory_notifier:signal(Notifier),
        ok = await_delivered(Notifier),
        Notifier ! {subscribe, self()},
        store_appended = recv_appended(1000)
    after
        sql_stream_store_in_memory_notifier:stop(Notifier)
    end.

%% Subscribe halfway through the quiet wait. The next poll stays
%% inside the window that started when the previous poll returned.
%% A reset would land a full interval after the subscribe, past that
%% window.
subscribe_during_quiet_wait_does_not_reset_interval(Config) ->
    Store = store(Config),
    Interval = 200,
    Slack = 60,
    Notifier = sql_stream_store_notifier:start(Store, Interval),
    Subscriber = spawn(fun() -> receive stop -> ok end end),
    try
        ok = trace_head(Notifier),
        T0 = await_poll_return(Notifier, 1000),
        ok = flush_traces(Notifier),
        receive after Interval div 2 -> ok end,
        Notifier ! {subscribe, Subscriber},
        SubscribedAt = erlang:monotonic_time(millisecond),
        WindowEnd = T0 + Interval + Slack,
        ct:pal(
            "quiet wait t0=~p subscribed=~p window_end=~p interval=~p",
            [T0, SubscribedAt, WindowEnd, Interval]
        ),
        true = SubscribedAt + Interval > WindowEnd,
        PolledAt = await_poll_call(Notifier, WindowEnd),
        ct:pal("quiet wait polled=~p", [PolledAt]),
        true = PolledAt > SubscribedAt,
        true = PolledAt =< WindowEnd
    after
        exit(Subscriber, kill),
        untrace(Notifier),
        sql_stream_store_notifier:stop(Notifier)
    end.

store(Config) ->
    maps:get(store, proplists:get_value(fixture, Config)).

append(Store, StreamId, Expected, Messages) ->
    sql_stream_store:append_to_stream(Store, StreamId, Expected, Messages).

subscribe_all(Store, Parent) ->
    sql_stream_store:subscribe_to_all(
        Store,
        ?POSITION_END,
        fun(_Sub, Message) -> Parent ! {msg, Message} end,
        undefined,
        undefined,
        true
    ).

recv_msg(Timeout) ->
    receive
        {msg, Message} ->
            {msg, Message}
    after Timeout ->
        timeout
    end.

recv_appended(Timeout) ->
    receive
        store_appended ->
            store_appended
    after Timeout ->
        timeout
    end.

%% `signal/1` has returned, so `signal` is already queued or consumed.
%% Queue 0 and `waiting` means `deliver` has been received too.
await_delivered(Pid) ->
    Deadline = erlang:monotonic_time(millisecond) + 1000,
    await_delivered(Pid, Deadline).

await_delivered(Pid, Deadline) ->
    case process_info(Pid, [status, message_queue_len]) of
        [{status, waiting}, {message_queue_len, 0}] ->
            ok;
        Info ->
            case erlang:monotonic_time(millisecond) >= Deadline of
                true ->
                    error({deliver_timeout, Info});
                false ->
                    receive after 1 -> ok end,
                    await_delivered(Pid, Deadline)
            end
    end.

trace_head(Pid) ->
    _ = erlang:trace(Pid, true, [call]),
    _ = erlang:trace_pattern(
        {sql_stream_store, read_head_position, 1},
        [{'_', [], [{return_trace}]}],
        []
    ),
    ok.

untrace(Pid) ->
    try erlang:trace(Pid, false, [call])
    catch
        _:_ ->
            ok
    end,
    try erlang:trace_pattern({sql_stream_store, read_head_position, 1}, false, [])
    catch
        _:_ ->
            ok
    end,
    _ = flush_traces(Pid),
    ok.

flush_traces(Pid) ->
    receive
        {trace, Pid, _, _} ->
            flush_traces(Pid);
        {trace, Pid, _, _, _} ->
            flush_traces(Pid)
    after 0 ->
        ok
    end.

await_polled_head(Pid, Head, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    await_polled_head(Pid, Head, Deadline, Timeout).

await_polled_head(Pid, Head, Deadline, Timeout) ->
    Left = Deadline - erlang:monotonic_time(millisecond),
    case Left > 0 of
        false ->
            error({head_not_polled, Head, Timeout});
        true ->
            receive
                {trace, Pid, return_from, {sql_stream_store, read_head_position, 1}, {ok, Seen}}
                    when Seen >= Head ->
                    ok;
                {trace, Pid, _, _} ->
                    await_polled_head(Pid, Head, Deadline, Timeout);
                {trace, Pid, _, _, _} ->
                    await_polled_head(Pid, Head, Deadline, Timeout)
            after Left ->
                error({head_not_polled, Head, Timeout})
            end
    end.

%% Time we observed a poll return. The quiet wait starts just after
%% that return, when the head did not move.
await_poll_return(Pid, Timeout) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    await_poll_return(Pid, Deadline, Timeout).

await_poll_return(Pid, Deadline, Timeout) ->
    Left = Deadline - erlang:monotonic_time(millisecond),
    case Left > 0 of
        false ->
            error({poll_return_timeout, Timeout});
        true ->
            receive
                {trace, Pid, return_from, {sql_stream_store, read_head_position, 1}, _Result} ->
                    erlang:monotonic_time(millisecond);
                {trace, Pid, _, _} ->
                    await_poll_return(Pid, Deadline, Timeout);
                {trace, Pid, _, _, _} ->
                    await_poll_return(Pid, Deadline, Timeout)
            after Left ->
                error({poll_return_timeout, Timeout})
            end
    end.

%% Time we observed the next poll call. Missing it by `WindowEnd` is
%% the reset: the poll was pushed out of the original window.
await_poll_call(Pid, WindowEnd) ->
    Left = WindowEnd - erlang:monotonic_time(millisecond),
    case Left > 0 of
        false ->
            error({poll_outside_window, WindowEnd});
        true ->
            receive
                {trace, Pid, call, {sql_stream_store, read_head_position, _Args}} ->
                    erlang:monotonic_time(millisecond);
                {trace, Pid, _, _} ->
                    await_poll_call(Pid, WindowEnd);
                {trace, Pid, _, _, _} ->
                    await_poll_call(Pid, WindowEnd)
            after Left ->
                error({poll_outside_window, WindowEnd})
            end
    end.
