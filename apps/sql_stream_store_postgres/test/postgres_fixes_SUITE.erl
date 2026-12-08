%%%-------------------------------------------------------------------
%% @doc Postgres phases 1, 3, and 7. Not an acceptance wrapper.
%%
%% An expired first page must not repeat its start, and must not jump
%% to the stream head. Append retries 40P01 once. Set-metadata scavenges
%% inline. Head reads allow `$deleted`. Bad read arguments fail before SQL.
%% @end
%%%-------------------------------------------------------------------

-module(postgres_fixes_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    append_retries_deadlock_once/1,
    reads_reject_bad_args_before_sql/1,
    expired_stream_page_read_next_returns_live/1,
    expired_all_page_does_not_spin/1,
    expired_all_subscription_delivers_live/1,
    deleted_stream_head_is_readable/1,
    async_scavenge_purges_before_set_metadata_returns/1,
    set_metadata_newline_succeeds/1,
    omitted_user_metadata_is_empty/1,
    backwards_end_and_count_one_still_read/1
]).

%% Matches sql_stream_store_subscription's default page size. The
%% subscription test appends this many expired messages so the first
%% pull is an empty filtered page.
-define(SUB_PAGE, 10).
-define(PAGE, 2).
-define(T0, {{2016, 1, 1}, {0, 0, 0}}).

suite() ->
    [
        {timetrap, {minutes, 5}},
        {ct_hooks, [{sql_stream_store_ct_hook, [
            {store_factory, {sql_stream_store_postgres_fixture, start, []}}
        ]}]}
    ].

all() ->
    [
        append_retries_deadlock_once,
        reads_reject_bad_args_before_sql,
        expired_stream_page_read_next_returns_live,
        expired_all_page_does_not_spin,
        expired_all_subscription_delivers_live,
        deleted_stream_head_is_readable,
        async_scavenge_purges_before_set_metadata_returns,
        set_metadata_newline_succeeds,
        omitted_user_metadata_is_empty,
        backwards_end_and_count_one_still_read
    ].

init_per_testcase(Case, Config) when
    Case =:= append_retries_deadlock_once;
    Case =:= reads_reject_bad_args_before_sql
->
    Config;
init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    case proplists:get_value(fixture, Config) of
        undefined ->
            Config;
        Fixture ->
            ok = sql_stream_store_postgres_fixture:stop(Fixture),
            Config
    end.

%% Two attempts. A second deadlock is returned. Another error is not retried.
append_retries_deadlock_once(_Config) ->
    Calls = counters:new(1, []),
    {error, deadlock} = sql_stream_store_postgres_store:append_with_retry(fun() ->
        counters:add(Calls, 1, 1),
        {error, deadlock}
    end),
    2 = counters:get(Calls, 1),
    Once = counters:new(1, []),
    {ok, retried} = sql_stream_store_postgres_store:append_with_retry(fun() ->
        counters:add(Once, 1, 1),
        case counters:get(Once, 1) of
            1 ->
                {error, deadlock};
            2 ->
                {ok, retried}
        end
    end),
    2 = counters:get(Once, 1),
    {error, wrong_expected_version} = sql_stream_store_postgres_store:append_with_retry(fun() ->
        {error, wrong_expected_version}
    end).

%% The connect fun is not called. A check after SQL would raise here.
reads_reject_bad_args_before_sql(_Config) ->
    {ok, Pid} = sql_stream_store_postgres_store:start(#{
        connect => fun() -> error(should_not_connect) end,
        schema => <<"dbo">>
    }),
    Store = sql_stream_store:store(sql_stream_store_postgres_store, Pid),
    try
        {error, badarg} = sql_stream_store:read_stream_forwards(Store, <<"s">>, -1, 1, true),
        {error, badarg} = sql_stream_store:read_stream_forwards(Store, <<"s">>, -2, 1, true),
        {error, badarg} = sql_stream_store:read_all_forwards(Store, -1, 1, true),
        {error, badarg} = sql_stream_store:read_all_forwards(Store, -2, 1, true),
        {error, badarg} = sql_stream_store:read_stream_backwards(Store, <<"s">>, -2, 1, true),
        {error, badarg} = sql_stream_store:read_all_backwards(Store, -2, 1, true),
        {error, badarg} = sql_stream_store:read_stream_forwards(Store, <<"s">>, 0, 0, true),
        {error, badarg} = sql_stream_store:read_stream_forwards(Store, <<"s">>, 0, -1, true),
        {error, badarg} = sql_stream_store:read_stream_backwards(Store, <<"s">>, -1, 0, true),
        {error, badarg} = sql_stream_store:read_all_forwards(Store, 0, 0, true),
        {error, badarg} = sql_stream_store:read_all_forwards(Store, 0, -1, true),
        {error, badarg} = sql_stream_store:read_all_backwards(Store, -1, 0, true),
        {error, badarg} = sql_stream_store:read_all_backwards(Store, -1, -1, true)
    after
        ok = sql_stream_store:dispose(Store)
    end.

%% Page size 2, two expired, one live. The live message is the probe.
%% Next must start at it. The stream head would skip it.
expired_stream_page_read_next_returns_live(Config) ->
    Store = store(Config),
    StreamId = <<"expired-stream">>,
    {_Expired, Live} = append_expired_then_live(Config, Store, StreamId, ?PAGE),
    {ok, Page} = sql_stream_store:read_stream_forwards(Store, StreamId, 0, ?PAGE, true),
    [] = Page#read_stream_page.messages,
    false = Page#read_stream_page.is_end,
    0 = Page#read_stream_page.from_stream_version,
    true = Page#read_stream_page.next_stream_version =/= 0,
    {ok, Next} = sql_stream_store:read_next(Page),
    true = Next#read_stream_page.from_stream_version =/= Page#read_stream_page.from_stream_version,
    [Got] = [
        Message || Message <- Next#read_stream_page.messages,
        Message#stream_message.message_id =:= Live
    ],
    Live = Got#stream_message.message_id,
    true = Got#stream_message.stream_version =:= Next#read_stream_page.from_stream_version.

%% Same shape on read-all. A second empty page at the same position fails.
expired_all_page_does_not_spin(Config) ->
    Store = store(Config),
    StreamId = <<"expired-all">>,
    {_Expired, Live} = append_expired_then_live(Config, Store, StreamId, ?PAGE),
    {ok, Page} = sql_stream_store:read_all_forwards(Store, 0, ?PAGE, true),
    LiveMessage = walk_all(Page, []),
    Live = LiveMessage#stream_message.message_id.

%% `undefined` reads position 0. Passing 0 continues after position 0
%% and would skip the expired run. Default page size is 10, so the
%% first pull is entirely expired and the live message is the probe.
expired_all_subscription_delivers_live(Config) ->
    Store = store(Config),
    StreamId = <<"expired-sub">>,
    {_Expired, Live} = append_expired_then_live(Config, Store, StreamId, ?SUB_PAGE),
    Parent = self(),
    {ok, Sub} = sql_stream_store:subscribe_to_all(
        Store,
        undefined,
        fun(_Sub, Message) -> Parent ! {msg, Message} end,
        fun(Reason) -> Parent ! {dropped, Reason} end,
        fun(Caught) -> Parent ! {caught_up, Caught} end,
        true
    ),
    try
        Received = collect_until_caught_up(5000, []),
        true = lists:any(
            fun(Message) -> Message#stream_message.message_id =:= Live end,
            Received
        ),
        LiveCount = length([
            Message || Message <- Received,
            Message#stream_message.message_id =:= Live
        ]),
        1 = LiveCount
    after
        ok = sql_stream_store:dispose_subscription(Sub)
    end.

deleted_stream_head_is_readable(Config) ->
    Store = store(Config),
    StreamId = <<"tracked-delete">>,
    [Message] = sql_stream_store_acceptance:messages([1]),
    {ok, _} = sql_stream_store:append_to_stream(
        Store,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [Message]
    ),
    ok = sql_stream_store:delete_stream(Store, StreamId, 0),
    {ok, Position} = sql_stream_store:read_stream_head_position(Store, <<"$deleted">>),
    {ok, Version} = sql_stream_store:read_stream_head_version(Store, <<"$deleted">>),
    true = is_integer(Position) andalso Position >= 0,
    true = is_integer(Version) andalso Version >= 0,
    {error, {badarg, stream_id}} = sql_stream_store:append_to_stream(
        Store,
        <<"$deleted">>,
        ?EXPECTED_VERSION_ANY,
        [Message]
    ),
    {error, {badarg, stream_id}} = sql_stream_store:delete_stream(
        Store,
        <<"$deleted">>,
        ?EXPECTED_VERSION_ANY
    ).

%% The fixture flag is false. This store sets it true. Append uses the
%% fixture so the spawned append scavenge is not racing the inline one.
async_scavenge_purges_before_set_metadata_returns(Config) ->
    FixtureStore = store(Config),
    Async = start_async(Config),
    try
        StreamId = <<"async-scavenge">>,
        [First, Second] = sql_stream_store_acceptance:messages([1, 2]),
        {ok, _} = sql_stream_store:append_to_stream(
            FixtureStore,
            StreamId,
            ?EXPECTED_VERSION_NO_STREAM,
            [First, Second]
        ),
        {ok, _} = sql_stream_store:set_stream_metadata(
            Async,
            StreamId,
            ?EXPECTED_VERSION_ANY,
            undefined,
            1,
            <<"meta">>
        ),
        {ok, Page} = sql_stream_store:read_stream_forwards(Async, StreamId, 0, 10, true),
        [Kept] = Page#read_stream_page.messages,
        KeptId = Second#new_stream_message.message_id,
        KeptId = Kept#stream_message.message_id
    after
        ok = sql_stream_store:dispose(Async)
    end.

set_metadata_newline_succeeds(Config) ->
    Store = store(Config),
    {ok, #set_stream_metadata_result{}} = sql_stream_store:set_stream_metadata(
        Store,
        <<"newline-meta">>,
        ?EXPECTED_VERSION_ANY,
        undefined,
        undefined,
        <<"line1\nline2">>
    ).

%% Omitted and null user metadata read back as empty. Deletion still
%% stores SQL NULL and reads `undefined`.
omitted_user_metadata_is_empty(Config) ->
    Store = store(Config),
    StreamId = <<"omitted-meta">>,
    Omitted = user_message(1, undefined),
    NullMeta = user_message(2, null),
    undefined = Omitted#new_stream_message.json_metadata,
    {ok, _} = sql_stream_store:append_to_stream(
        Store,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [Omitted, NullMeta]
    ),
    {ok, Page} = sql_stream_store:read_stream_forwards(Store, StreamId, 0, 10, true),
    [First, Second] = Page#read_stream_page.messages,
    <<>> = First#stream_message.json_metadata,
    <<>> = Second#stream_message.json_metadata,
    ok = sql_stream_store:delete_message(Store, StreamId, Omitted#new_stream_message.message_id),
    {ok, DeletedPage} = sql_stream_store:read_stream_forwards(
        Store,
        ?DELETED_STREAM_ID,
        0,
        10,
        true
    ),
    [Deleted] = DeletedPage#read_stream_page.messages,
    undefined = Deleted#stream_message.json_metadata.

backwards_end_and_count_one_still_read(Config) ->
    Store = store(Config),
    StreamId = <<"guards-ok">>,
    [First, Second] = sql_stream_store_acceptance:messages([1, 2]),
    {ok, _} = sql_stream_store:append_to_stream(
        Store,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [First, Second]
    ),
    {ok, StreamPage} = sql_stream_store:read_stream_backwards(
        Store,
        StreamId,
        ?STREAM_VERSION_END,
        1,
        true
    ),
    [Newest] = StreamPage#read_stream_page.messages,
    NewestId = Second#new_stream_message.message_id,
    NewestId = Newest#stream_message.message_id,
    {ok, AllPage} = sql_stream_store:read_all_backwards(Store, ?POSITION_END, 1, true),
    [Head] = AllPage#read_all_page.messages,
    NewestId = Head#stream_message.message_id,
    {ok, One} = sql_stream_store:read_stream_forwards(Store, StreamId, 0, 1, true),
    [Only] = One#read_stream_page.messages,
    FirstId = First#new_stream_message.message_id,
    FirstId = Only#stream_message.message_id.

store(Config) ->
    maps:get(store, proplists:get_value(fixture, Config)).

start_async(Config) ->
    Fixture = proplists:get_value(fixture, Config),
    Database = maps:get(database, Fixture),
    Connect = fun() -> sql_stream_store_postgres_container:connect(Database) end,
    {ok, Pid} = sql_stream_store_postgres_store:start(#{
        connect => Connect,
        schema => <<"dbo">>,
        get_utc_now => fun() -> erlang:system_time(microsecond) end,
        scavenge_asynchronously => true
    }),
    sql_stream_store:store(sql_stream_store_postgres_store, Pid).

append_expired_then_live(Config, Store, StreamId, ExpiredCount) ->
    Clock = freeze(Config),
    Expired = sql_stream_store_acceptance:messages(lists:seq(1, ExpiredCount)),
    [Live] = sql_stream_store_acceptance:messages([ExpiredCount + 1]),
    {ok, _} = sql_stream_store:append_to_stream(
        Store,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        Expired
    ),
    advance(Clock, 60),
    {ok, _} = sql_stream_store:append_to_stream(
        Store,
        StreamId,
        ?EXPECTED_VERSION_ANY,
        [Live]
    ),
    {ok, _} = sql_stream_store:set_stream_metadata(
        Store,
        StreamId,
        ?EXPECTED_VERSION_ANY,
        30,
        undefined,
        <<"meta">>
    ),
    {[Message#new_stream_message.message_id || Message <- Expired], Live#new_stream_message.message_id}.

walk_all(#read_all_page{is_end = false, messages = [], from_position = From} = Page, Seen) ->
    case lists:member(From, Seen) of
        true ->
            error({spun, From, Seen});
        false ->
            {ok, Next} = sql_stream_store:read_next(Page),
            walk_all(Next, [From | Seen])
    end;
walk_all(#read_all_page{messages = Messages} = Page, _Seen) ->
    case [Message || Message <- Messages, not is_deleted_or_meta(Message)] of
        [Live | _] ->
            Live;
        [] when Page#read_all_page.is_end ->
            error({live_missing, Page});
        [] ->
            {ok, Next} = sql_stream_store:read_next(Page),
            walk_all(Next, [])
    end.

is_deleted_or_meta(#stream_message{stream_id = <<$$, _/binary>>}) ->
    true;
is_deleted_or_meta(_) ->
    false.

collect_until_caught_up(Timeout, Acc) ->
    Deadline = erlang:monotonic_time(millisecond) + Timeout,
    collect_until_caught_up1(Deadline, Acc).

collect_until_caught_up1(Deadline, Acc) ->
    Wait = Deadline - erlang:monotonic_time(millisecond),
    receive
        {msg, Message} ->
            collect_until_caught_up1(Deadline, [Message | Acc]);
        {caught_up, false} ->
            collect_until_caught_up1(Deadline, Acc);
        {caught_up, true} ->
            lists:reverse(Acc);
        {dropped, Reason} ->
            error({dropped, Reason, lists:reverse(Acc)})
    after max(0, Wait) ->
        error({timeout, lists:reverse(Acc)})
    end.

user_message(Number, Metadata) ->
    #new_stream_message{
        message_id = sql_stream_store_acceptance:message_id(Number),
        type = <<"type">>,
        json_data = ?DEFAULT_JSON_DATA,
        json_metadata = Metadata
    }.

freeze(Config) ->
    Ref = atomics:new(1, [{signed, true}]),
    atomics:put(Ref, 1, utc_us(?T0)),
    ok = sql_stream_store_acceptance:set_utc_now(Config, fun() -> atomics:get(Ref, 1) end),
    Ref.

advance(Ref, Seconds) ->
    atomics:add(Ref, 1, Seconds * 1000000).

utc_us({{Y, M, D}, {H, Min, S}}) ->
    Seconds = calendar:datetime_to_gregorian_seconds({{Y, M, D}, {H, Min, S}}),
    Epoch = calendar:datetime_to_gregorian_seconds({{1970, 1, 1}, {0, 0, 0}}),
    (Seconds - Epoch) * 1000000.
