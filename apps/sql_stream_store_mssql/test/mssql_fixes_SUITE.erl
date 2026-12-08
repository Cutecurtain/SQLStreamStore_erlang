%%%-------------------------------------------------------------------
%% @doc MSSQL phases 1, 4, and 7. Not an acceptance wrapper.
%%
%% An expired first page must not repeat its start, and must not jump
%% to the stream head. A 500-message append is past the 2100-parameter
%% limit. Head reads allow `$deleted`. Bad read arguments fail before
%% SQL. Omitted user metadata is empty, not NULL.
%% @end
%%%-------------------------------------------------------------------

-module(mssql_fixes_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-compile({nowarn_deprecated_function, [{odbc, sql_query, 3}]}).

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    reads_reject_bad_args_before_sql/1,
    expired_stream_page_read_next_returns_live/1,
    expired_all_page_does_not_spin/1,
    expired_all_subscription_delivers_live/1,
    append_500_messages/1,
    created_keeps_milliseconds/1,
    omitted_user_metadata_is_empty/1,
    deleted_stream_head_is_readable/1,
    backwards_end_and_count_one_still_read/1
]).

%% Matches sql_stream_store_subscription's default page size. The
%% subscription test appends this many expired messages so the first
%% pull is an empty filtered page.
-define(SUB_PAGE, 10).
-define(PAGE, 2).
-define(LARGE, 500).
-define(T0, {{2016, 1, 1}, {0, 0, 0}}).

suite() ->
    [{timetrap, {minutes, 10}}].

all() ->
    [
        reads_reject_bad_args_before_sql,
        expired_stream_page_read_next_returns_live,
        expired_all_page_does_not_spin,
        expired_all_subscription_delivers_live,
        append_500_messages,
        created_keeps_milliseconds,
        omitted_user_metadata_is_empty,
        deleted_stream_head_is_readable,
        backwards_end_and_count_one_still_read
    ].

init_per_testcase(reads_reject_bad_args_before_sql, Config) ->
    Config;
init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    case proplists:get_value(fixture, Config) of
        undefined ->
            Config;
        Fixture ->
            ok = sql_stream_store_mssql_fixture:stop(Fixture),
            Config
    end.

%% The connect fun is not called. A check after SQL would raise here.
reads_reject_bad_args_before_sql(_Config) ->
    {ok, Pid} = sql_stream_store_mssql_store:start(#{
        connect => fun() -> error(should_not_connect) end,
        schema => <<"dbo">>
    }),
    Store = sql_stream_store:store(sql_stream_store_mssql_store, Pid),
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

%% `undefined` starts the pull at position 0. Passing 0 continues after
%% position 0 and would skip the expired run. Default page size is 10,
%% so the first pull is entirely expired and the live message is the probe.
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
        Received = collect_until_caught_up(15000, []),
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

%% Past one INSERT of five bound parameters per message. Two chunks of
%% 400 and 100. Read back across the boundary.
append_500_messages(Config) ->
    Store = store(Config),
    StreamId = <<"large-append">>,
    Messages = sql_stream_store_acceptance:messages(lists:seq(1, ?LARGE)),
    {ok, #append_result{current_version = Version}} = sql_stream_store:append_to_stream(
        Store,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        Messages
    ),
    ?LARGE - 1 = Version,
    {ok, Page} = sql_stream_store:read_stream_forwards(Store, StreamId, 0, 100, true),
    Got = walk_stream(Page, []),
    ?LARGE = length(Got),
    Expected = [Message#new_stream_message.message_id || Message <- Messages],
    Expected = [Message#stream_message.message_id || Message <- Got],
    Versions = [Message#stream_message.stream_version || Message <- Got],
    Versions = lists:seq(0, ?LARGE - 1).

%% The column is DATETIME. A whole-second bind would store `.000`.
%% 123 ms is a DATETIME increment, so the stored value keeps it.
created_keeps_milliseconds(Config) ->
    Store = store(Config),
    StreamId = <<"milli-created">>,
    Micro = utc_us(?T0) + 123000,
    ok = sql_stream_store_acceptance:set_utc_now(Config, fun() -> Micro end),
    [Message] = sql_stream_store_acceptance:messages([1]),
    {ok, _} = sql_stream_store:append_to_stream(
        Store,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [Message]
    ),
    Text = string:trim(created_text(Config, Message#new_stream_message.message_id)),
    true = lists:suffix(".123", Text).

%% Omitted and null user metadata read back as empty. Deletion messages
%% are built with `json_metadata = <<>>` already. Do not treat that as
%% the user-append coercion, and do not change it to NULL.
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
    <<>> = Deleted#stream_message.json_metadata,
    <<"$message-deleted">> = Deleted#stream_message.type.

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

walk_stream(#read_stream_page{is_end = true, messages = Messages}, Acc) ->
    lists:reverse(Acc, Messages);
walk_stream(#read_stream_page{messages = Messages} = Page, Acc) ->
    {ok, Next} = sql_stream_store:read_next(Page),
    walk_stream(Next, lists:reverse(Messages, Acc)).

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

created_text(Config, MessageId) ->
    Fixture = proplists:get_value(fixture, Config),
    Sql =
        "SELECT CONVERT(varchar(23), Created, 121) FROM dbo.Messages WHERE Id = '" ++
        binary_to_list(MessageId) ++ "'",
    Result = odbc:sql_query(
        maps:get(connection, Fixture),
        Sql,
        sql_stream_store_mssql_conn:command_timeout()
    ),
    flat_text(first_value(Result)).

first_value({selected, _, [Row | _]}) ->
    row_value(Row);
first_value([{selected, _, [Row | _]} | _]) ->
    row_value(Row);
first_value(Other) ->
    error({unexpected_created, Other}).

row_value(Row) when is_tuple(Row) ->
    element(1, Row);
row_value([Value | _]) ->
    Value.

flat_text(Bin) when is_binary(Bin) ->
    case unicode:characters_to_list(Bin, {utf16, little}) of
        List when is_list(List) ->
            List;
        _ ->
            binary_to_list(Bin)
    end;
flat_text(List) when is_list(List) ->
    List.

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
