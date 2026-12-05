%%%-------------------------------------------------------------------
%% @doc Subscription acceptance cases. One function per live Fact in
%% AcceptanceTests.Subscriptions.cs. The four skipped C# tests stay
%% skipped with the same reasons.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_acceptance_subscriptions).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([all/0, skipped/0]).
-export([
    'Can_subscribe_to_a_stream_from_start'/1,
    'When_subscribe_to_a_stream_and_receive_message_then_should_get_subscription_instance'/1,
    'Can_subscribe_to_a_stream_from_start_before_messages_are_written'/1,
    'Can_subscribe_to_all_stream_from_start'/1,
    'When_subscribe_to_all_and_receive_message_then_should_get_subscription_instance'/1,
    'Can_subscribe_to_all_stream_from_start_before_messages_are_written'/1,
    'Can_subscribe_to_a_stream_from_end'/1,
    'Given_non_empty_streamstore_can_subscribe_to_all_stream_from_end'/1,
    'Given_empty_streamstore_can_subscribe_to_all_stream_from_end'/1,
    'Can_subscribe_to_a_stream_from_a_specific_version'/1,
    'Can_have_multiple_subscriptions_to_all'/1,
    'Can_have_multiple_subscriptions_to_stream'/1,
    'When_delete_then_deleted_message_should_have_correct_position'/1,
    'When_exception_throw_by_stream_subscriber_then_should_drop_subscription_with_reason_SubscriberError'/1,
    'When_stream_subscription_disposed_then_should_drop_subscription_with_reason_Disposed'/1,
    'When_stream_subscription_dropped_then_should_supply_subscription_instance'/1,
    'When_stream_subscription_disposed_while_handling_messages_then_should_drop_subscription_with_reason_Disposed'/1,
    'Can_dispose_stream_subscription_multiple_times'/1,
    'When_exception_throw_by_all_stream_subscriber_then_should_drop_subscription_with_reason_SubscriberError'/1,
    'When_all_stream_subscription_disposed_then_should_drop_subscription_with_reason_Disposed'/1,
    'When_all_stream_subscription_dropped_then_should_supply_subscription_instance'/1,
    'When_all_stream_subscription_disposed_while_handling_messages_then_should_drop_subscription_with_reason_Disposed'/1,
    'Can_dispose_all_stream_subscription_multiple_times'/1,
    'When_caught_up_to_all_then_then_should_notify'/1,
    'When_caught_up_to_all_then_then_should_notify_only_twice'/1,
    'When_caughtup_to_stream_then_then_should_notify'/1,
    'When_falls_behind_on_all_then_then_should_notify'/1,
    'When_falls_behind_on_stream_then_then_should_notify'/1,
    'When_dispose_store_then_should_dispose_stream_subscriptions'/1,
    'When_dispose_store_then_should_dispose_all_stream_subscriptions'/1,
    'When_subscribe_to_stream_and_append_messages_then_should_receive_message'/1,
    'When_subscribe_to_all_with_empty_store_should_raise_has_caught_up'/1,
    'When_subscribe_to_stream_with_empty_store_should_raise_has_caught_up'/1
]).

-define(A, sql_stream_store_acceptance).

all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info, Name =/= all, Name =/= skipped].

skipped() ->
    #{
        'Can_have_multiple_subscriptions_to_all' => "Hanging on CI. DH to investigate",
        'Can_have_multiple_subscriptions_to_stream' => "Hanging on CI. DH to investigate",
        'When_all_stream_subscription_disposed_then_should_drop_subscription_with_reason_Disposed' =>
            "Race condition in CI. To investigate DH",
        'When_dispose_store_then_should_dispose_all_stream_subscriptions' =>
            "Race condition. Disabling to get green CI. To be addressed. DH"
    }.

'Can_subscribe_to_a_stream_from_start'(Config) ->
    append_messages(Config, "stream-1", 10),
    append_messages(Config, "stream-2", 10),
    Parent = self(),
    {ok, Sub} = subscribe_stream(Config, "stream-1", ?STREAM_VERSION_NONE, fun(_S, Message) ->
        Parent ! {msg, Message}
    end, undefined, undefined),
    try
        append_messages(Config, "stream-1", 2),
        {Message, Received} = collect_until(fun(M) -> M#stream_message.stream_version =:= 11 end, 10000),
        12 = length(Received),
        <<"stream-1">> = Sub#stream_subscription.stream_id,
        <<"stream-1">> = Message#stream_message.stream_id,
        11 = Message#stream_message.stream_version,
        true = sql_stream_store:subscription_last_version(Sub) > 0
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

'When_subscribe_to_a_stream_and_receive_message_then_should_get_subscription_instance'(Config) ->
    append_messages(Config, "stream-1", 10),
    Parent = self(),
    {ok, Sub} = subscribe_stream(Config, "stream-1", ?STREAM_VERSION_NONE, fun(Received, _Message) ->
        Parent ! {sub, Received}
    end, undefined, undefined),
    try
        {sub, Received} = recv(10000),
        true = same_subscription(Received, Sub)
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

'Can_subscribe_to_a_stream_from_start_before_messages_are_written'(Config) ->
    Parent = self(),
    {ok, Sub} = subscribe_stream(Config, "stream-1", ?STREAM_VERSION_NONE, fun(_S, Message) ->
        Parent ! {msg, Message}
    end, undefined, undefined),
    try
        append_messages(Config, "stream-1", 2),
        {Message, Received} = collect_until(fun(M) -> M#stream_message.stream_version =:= 1 end, 10000),
        2 = length(Received),
        <<"stream-1">> = Sub#stream_subscription.stream_id,
        <<"stream-1">> = Message#stream_message.stream_id,
        1 = Message#stream_message.stream_version,
        true = sql_stream_store:subscription_last_version(Sub) > 0
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

'Can_subscribe_to_all_stream_from_start'(Config) ->
    append_messages(Config, "stream-1", 3),
    append_messages(Config, "stream-2", 3),
    Parent = self(),
    {ok, Sub} = subscribe_all(Config, ?POSITION_NONE, fun(_S, Message) ->
        Parent ! {msg, Message}
    end, undefined, undefined),
    try
        append_messages(Config, "stream-1", 1),
        {_Message, Received} = collect_until(
            fun(M) ->
                M#stream_message.stream_id =:= <<"stream-1">> andalso
                    M#stream_message.stream_version =:= 3
            end,
            10000
        ),
        7 = length(Received)
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

'When_subscribe_to_all_and_receive_message_then_should_get_subscription_instance'(Config) ->
    append_messages(Config, "stream-1", 10),
    Parent = self(),
    {ok, Sub} = subscribe_all(Config, ?POSITION_NONE, fun(Received, _Message) ->
        Parent ! {sub, Received}
    end, undefined, undefined),
    try
        {sub, Received} = recv(10000),
        true = same_subscription(Received, Sub)
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

'Can_subscribe_to_all_stream_from_start_before_messages_are_written'(Config) ->
    Parent = self(),
    {ok, Sub} = subscribe_all(Config, ?POSITION_NONE, fun(_S, Message) ->
        Parent ! {msg, Message}
    end, undefined, undefined),
    try
        append_messages(Config, "stream-1", 3),
        append_messages(Config, "stream-2", 3),
        append_messages(Config, "stream-1", 1),
        {_Message, Received} = collect_until(
            fun(M) ->
                M#stream_message.stream_id =:= <<"stream-1">> andalso
                    M#stream_message.stream_version =:= 3
            end,
            5000
        ),
        7 = length(Received)
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

'Can_subscribe_to_a_stream_from_end'(Config) ->
    append_messages(Config, "stream-1", 10),
    append_messages(Config, "stream-2", 10),
    Parent = self(),
    {ok, Sub} = subscribe_stream(Config, "stream-1", ?STREAM_VERSION_END, fun(_S, Message) ->
        Parent ! {msg, Message}
    end, undefined, undefined),
    try
        ok = sql_stream_store:await_started(Sub),
        append_messages(Config, "stream-1", 2),
        {Message, Received} = collect_until(fun(M) -> M#stream_message.stream_version >= 11 end, 10000),
        2 = length(Received),
        <<"stream-1">> = Sub#stream_subscription.stream_id,
        <<"stream-1">> = Message#stream_message.stream_id,
        11 = Message#stream_message.stream_version,
        true = sql_stream_store:subscription_last_version(Sub) > 0
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

'Given_non_empty_streamstore_can_subscribe_to_all_stream_from_end'(Config) ->
    append_messages(Config, "stream-1", 10),
    append_messages(Config, "stream-2", 10),
    Parent = self(),
    {ok, Sub} = subscribe_all(Config, ?POSITION_END, fun(_S, Message) ->
        Parent ! {msg, Message}
    end, undefined, undefined),
    try
        ok = sql_stream_store:await_started(Sub),
        append_messages(Config, "stream-1", 2),
        {_Message, Received} = collect_until(
            fun(M) ->
                M#stream_message.stream_id =:= <<"stream-1">> andalso
                    M#stream_message.stream_version =:= 11
            end,
            10000
        ),
        2 = length(Received)
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

'Given_empty_streamstore_can_subscribe_to_all_stream_from_end'(Config) ->
    Parent = self(),
    {ok, Sub} = subscribe_all(Config, ?POSITION_END, fun(_S, Message) ->
        Parent ! {msg, Message}
    end, undefined, undefined),
    try
        ok = sql_stream_store:await_started(Sub),
        append_messages(Config, "stream-1", 10),
        {_Message, Received} = collect_until(
            fun(M) ->
                M#stream_message.stream_id =:= <<"stream-1">> andalso
                    M#stream_message.stream_version =:= 9
            end,
            10000
        ),
        10 = length(Received)
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

'Can_subscribe_to_a_stream_from_a_specific_version'(Config) ->
    append_messages(Config, "stream-1", 10),
    append_messages(Config, "stream-2", 10),
    Parent = self(),
    {ok, Sub} = subscribe_stream(Config, "stream-1", 7, fun(_S, Message) ->
        Parent ! {msg, Message}
    end, undefined, undefined),
    try
        append_messages(Config, "stream-1", 2),
        {Message, Received} = collect_until(fun(M) -> M#stream_message.stream_version =:= 11 end, 10000),
        4 = length(Received),
        <<"stream-1">> = Sub#stream_subscription.stream_id,
        <<"stream-1">> = Message#stream_message.stream_id,
        11 = Message#stream_message.stream_version,
        true = sql_stream_store:subscription_last_version(Sub) > 0
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

'Can_have_multiple_subscriptions_to_all'(_Config) ->
    {skip, "Hanging on CI. DH to investigate"}.

'Can_have_multiple_subscriptions_to_stream'(_Config) ->
    {skip, "Hanging on CI. DH to investigate"}.

'When_delete_then_deleted_message_should_have_correct_position'(Config) ->
    Parent = self(),
    {ok, Sub} = subscribe_all(Config, ?POSITION_NONE, fun(_S, Message) ->
        Parent ! {msg, Message}
    end, undefined, undefined),
    try
        append_messages(Config, "stream-1", 1),
        {_, SoFar} = collect_until(fun(M) -> M#stream_message.stream_id =:= <<"stream-1">> end, 10000),
        ok = sql_stream_store:delete_stream(?A:store(Config), <<"stream-1">>, ?EXPECTED_VERSION_ANY),
        {_Deleted, Received} = collect_until(fun(M) ->
            M#stream_message.stream_id =:= ?DELETED_STREAM_ID andalso
                M#stream_message.type =:= ?STREAM_DELETED_TYPE
        end, 10000, SoFar),
        true = (lists:nth(2, Received))#stream_message.position >
            (lists:nth(1, Received))#stream_message.position
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

'When_exception_throw_by_stream_subscriber_then_should_drop_subscription_with_reason_SubscriberError'(Config) ->
    Parent = self(),
    {ok, Sub} = subscribe_stream(
        Config,
        "stream-1",
        ?STREAM_VERSION_NONE,
        fun(_S, _M) -> error(boom) end,
        fun(_S, Reason, _E) -> Parent ! {dropped, Reason} end,
        undefined
    ),
    try
        {ok, _} = sql_stream_store:append_to_stream(
            ?A:store(Config),
            <<"stream-1">>,
            ?EXPECTED_VERSION_NO_STREAM,
            [event(<<"type">>)]
        ),
        {dropped, subscriber_error} = recv(10000)
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

'When_stream_subscription_disposed_then_should_drop_subscription_with_reason_Disposed'(Config) ->
    Parent = self(),
    {ok, Sub} = subscribe_stream(
        Config,
        "stream-1",
        ?STREAM_VERSION_END,
        fun(_S, _M) -> ok end,
        fun(_S, Reason, _E) -> Parent ! {dropped, Reason} end,
        undefined
    ),
    sql_stream_store:dispose_subscription(Sub),
    {dropped, disposed} = recv(10000).

'When_stream_subscription_dropped_then_should_supply_subscription_instance'(Config) ->
    Parent = self(),
    {ok, Sub} = subscribe_stream(
        Config,
        "stream-1",
        ?STREAM_VERSION_NONE,
        fun(_S, _M) -> ok end,
        fun(Received, _Reason, _E) -> Parent ! {sub, Received} end,
        undefined
    ),
    sql_stream_store:dispose_subscription(Sub),
    {sub, Received} = recv(10000),
    true = same_subscription(Received, Sub).

'When_stream_subscription_disposed_while_handling_messages_then_should_drop_subscription_with_reason_Disposed'(Config) ->
    Parent = self(),
    {ok, Sub} = subscribe_stream(
        Config,
        "stream-1",
        ?STREAM_VERSION_START,
        fun(_S, _M) ->
            Parent ! entered,
            timer:sleep(3000)
        end,
        fun(_S, Reason, _E) -> Parent ! {dropped, Reason} end,
        undefined
    ),
    try
        append_messages(Config, "stream-1", 2),
        entered = recv(10000),
        sql_stream_store:dispose_subscription(Sub),
        {dropped, disposed} = recv(10000)
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

'Can_dispose_stream_subscription_multiple_times'(Config) ->
    {ok, Sub} = subscribe_stream(
        Config,
        "stream-1",
        ?STREAM_VERSION_START,
        fun(_S, _M) -> ok end,
        undefined,
        undefined
    ),
    append_messages(Config, "stream-1", 2),
    ok = sql_stream_store:dispose_subscription(Sub),
    ok = sql_stream_store:dispose_subscription(Sub).

'When_exception_throw_by_all_stream_subscriber_then_should_drop_subscription_with_reason_SubscriberError'(Config) ->
    Parent = self(),
    {ok, Sub} = subscribe_all(
        Config,
        ?POSITION_NONE,
        fun(_S, _M) -> error(boom) end,
        fun(_S, Reason, _E) -> Parent ! {dropped, Reason} end,
        undefined
    ),
    try
        {ok, _} = sql_stream_store:append_to_stream(
            ?A:store(Config),
            <<"stream-1">>,
            ?EXPECTED_VERSION_NO_STREAM,
            [event(<<"type">>)]
        ),
        {dropped, subscriber_error} = recv(10000)
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

'When_all_stream_subscription_disposed_then_should_drop_subscription_with_reason_Disposed'(_Config) ->
    {skip, "Race condition in CI. To investigate DH"}.

'When_all_stream_subscription_dropped_then_should_supply_subscription_instance'(Config) ->
    Parent = self(),
    {ok, Sub} = subscribe_all(
        Config,
        ?POSITION_END,
        fun(_S, _M) -> ok end,
        fun(Received, _Reason, _E) -> Parent ! {sub, Received} end,
        undefined
    ),
    sql_stream_store:dispose_subscription(Sub),
    {sub, Received} = recv(10000),
    true = same_subscription(Received, Sub).

'When_all_stream_subscription_disposed_while_handling_messages_then_should_drop_subscription_with_reason_Disposed'(Config) ->
    Parent = self(),
    {ok, Sub} = subscribe_all(
        Config,
        ?POSITION_END,
        fun(_S, _M) ->
            Parent ! entered,
            timer:sleep(3000)
        end,
        fun(_S, Reason, _E) -> Parent ! {dropped, Reason} end,
        undefined
    ),
    try
        ok = sql_stream_store:await_started(Sub),
        append_messages(Config, "stream-1", 2),
        entered = recv(10000),
        sql_stream_store:dispose_subscription(Sub),
        {dropped, disposed} = recv(10000)
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

'Can_dispose_all_stream_subscription_multiple_times'(Config) ->
    {ok, Sub} = subscribe_all(
        Config,
        ?POSITION_START,
        fun(_S, _M) -> ok end,
        undefined,
        undefined
    ),
    append_messages(Config, "stream-1", 2),
    ok = sql_stream_store:dispose_subscription(Sub),
    ok = sql_stream_store:dispose_subscription(Sub).

'When_caught_up_to_all_then_then_should_notify'(Config) ->
    caught_up_once(Config, all, 5000).

'When_caught_up_to_all_then_then_should_notify_only_twice'(Config) ->
    append_messages(Config, "stream-1", 30),
    Parent = self(),
    {ok, Sub} = subscribe_all(Config, ?POSITION_NONE, fun(_S, _M) -> ok end, undefined, fun(Caught) ->
        Parent ! {caught_up, Caught}
    end),
    ok = sql_stream_store:set_max_count_per_read(Sub, 10),
    %% C# fails only if hasCaughtUp(true) is raised more than twice within 1s.
    true = count_true(1000) =< 2,
    ok = sql_stream_store:dispose_subscription(Sub).

'When_caughtup_to_stream_then_then_should_notify'(Config) ->
    caught_up_once(Config, stream, 5000).

'When_falls_behind_on_all_then_then_should_notify'(Config) ->
    %% The C# body completes on the first hasCaughtUp(true), not on a later false.
    caught_up_once(Config, all, 5000).

'When_falls_behind_on_stream_then_then_should_notify'(Config) ->
    caught_up_once(Config, stream, 5000).

'When_dispose_store_then_should_dispose_stream_subscriptions'(Config) ->
    Parent = self(),
    {ok, _Sub} = subscribe_stream(
        Config,
        "stream-1",
        ?STREAM_VERSION_NONE,
        fun(_S, _M) -> ok end,
        fun(_S, Reason, _E) -> Parent ! {dropped, Reason} end,
        undefined
    ),
    ok = sql_stream_store:dispose(?A:store(Config)),
    {dropped, disposed} = recv(5000).

'When_dispose_store_then_should_dispose_all_stream_subscriptions'(_Config) ->
    {skip, "Race condition. Disabling to get green CI. To be addressed. DH"}.

'When_subscribe_to_stream_and_append_messages_then_should_receive_message'(Config) ->
    Parent = self(),
    {ok, Sub} = subscribe_stream(Config, "stream-1", ?STREAM_VERSION_NONE, fun(_S, Message) ->
        Parent ! {stream, Message#stream_message.stream_id}
    end, undefined, undefined),
    try
        lists:foreach(fun(_) ->
            append_messages(Config, "stream-1", 1),
            append_messages(Config, "stream-2", 1),
            {stream, <<"stream-1">>} = recv(10000)
        end, [1, 2, 3])
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

'When_subscribe_to_all_with_empty_store_should_raise_has_caught_up'(Config) ->
    empty_caught_up(Config, all).

'When_subscribe_to_stream_with_empty_store_should_raise_has_caught_up'(Config) ->
    empty_caught_up(Config, stream).

caught_up_once(Config, Kind, Timeout) ->
    append_messages(Config, "stream-1", 30),
    Parent = self(),
    OnCaught = fun(true) -> Parent ! caught_up; (_) -> ok end,
    {ok, Sub} = subscribe_kind(Config, Kind, OnCaught),
    ok = sql_stream_store:set_max_count_per_read(Sub, 10),
    caught_up = recv(Timeout),
    ok = sql_stream_store:dispose_subscription(Sub).

empty_caught_up(Config, Kind) ->
    Parent = self(),
    {ok, Sub} = subscribe_kind(Config, Kind, fun(Caught) -> Parent ! {caught_up, Caught} end),
    try
        {caught_up, true} = recv(5000)
    after
        sql_stream_store:dispose_subscription(Sub)
    end.

subscribe_kind(Config, all, OnCaught) ->
    subscribe_all(Config, ?POSITION_NONE, fun(_S, _M) -> ok end, undefined, OnCaught);
subscribe_kind(Config, stream, OnCaught) ->
    subscribe_stream(Config, "stream-1", ?STREAM_VERSION_NONE, fun(_S, _M) -> ok end, undefined, OnCaught).

subscribe_stream(Config, StreamId, After, OnMessage, OnDropped, OnCaughtUp) ->
    sql_stream_store:subscribe_to_stream(
        ?A:store(Config),
        ?A:to_bin(StreamId),
        After,
        OnMessage,
        OnDropped,
        OnCaughtUp,
        true
    ).

subscribe_all(Config, After, OnMessage, OnDropped, OnCaughtUp) ->
    sql_stream_store:subscribe_to_all(
        ?A:store(Config),
        After,
        OnMessage,
        OnDropped,
        OnCaughtUp,
        true
    ).

append_messages(Config, StreamId, Count) ->
    Store = ?A:store(Config),
    Id = ?A:to_bin(StreamId),
    lists:foreach(fun(_) ->
        {ok, _} = sql_stream_store:append_to_stream(
            Store,
            Id,
            ?EXPECTED_VERSION_ANY,
            [event(<<"MyEvent">>)]
        )
    end, lists:seq(1, Count)).

event(Type) ->
    #new_stream_message{
        message_id = new_id(),
        type = Type,
        json_data = <<"{}">>,
        json_metadata = undefined
    }.

new_id() ->
    <<A:32, B:16, C:16, D:16, E:48>> = crypto:strong_rand_bytes(16),
    iolist_to_binary(io_lib:format(
        "~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b",
        [A, B, C, D, E]
    )).

collect_until(Pred, Timeout) ->
    collect_until(Pred, Timeout, []).

collect_until(Pred, Timeout, Acc) ->
    collect_until1(Pred, erlang:monotonic_time(millisecond) + Timeout, Acc).

collect_until1(Pred, Deadline, Acc) ->
    Wait = Deadline - erlang:monotonic_time(millisecond),
    case Wait =< 0 of
        true ->
            error({timeout, Acc});
        false ->
            receive
                {msg, Message} ->
                    Acc1 = Acc ++ [Message],
                    case Pred(Message) of
                        true ->
                            {Message, Acc1};
                        false ->
                            collect_until1(Pred, Deadline, Acc1)
                    end
            after Wait ->
                error({timeout, Acc})
            end
    end.

recv(Timeout) ->
    receive
        Message ->
            Message
    after Timeout ->
        error({timeout, Timeout})
    end.

count_true(Timeout) ->
    count_true(erlang:monotonic_time(millisecond) + Timeout, 0).

count_true(Deadline, Count) ->
    Wait = Deadline - erlang:monotonic_time(millisecond),
    case Wait =< 0 of
        true ->
            Count;
        false ->
            receive
                {caught_up, true} ->
                    count_true(Deadline, Count + 1);
                {caught_up, false} ->
                    count_true(Deadline, Count)
            after Wait ->
                Count
            end
    end.

same_subscription(#stream_subscription{pid = Pid}, #stream_subscription{pid = Pid}) ->
    true;
same_subscription(#all_stream_subscription{pid = Pid}, #all_stream_subscription{pid = Pid}) ->
    true;
same_subscription(_, _) ->
    false.
