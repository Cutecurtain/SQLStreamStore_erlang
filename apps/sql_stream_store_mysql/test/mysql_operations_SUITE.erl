%%%-------------------------------------------------------------------
%% @doc MySQL-only operations. These are commented out in
%% MySqlStreamStoreAcceptanceTests.cs. Extra coverage, not a
%% substitute for the acceptance suite.
%%
%% Not registered on the root CT hook. Default `rebar3 ct` stays on
%% the Postgres fixture.
%% @end
%%%-------------------------------------------------------------------

-module(mysql_operations_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

%% `sql_stream_store_subscription` default page. Not exported.
-define(SUBSCRIPTION_PAGE, 10).
-define(AGED_T0, {{2016, 1, 1}, {0, 0, 0}}).

-export([
    suite/0,
    all/0,
    init_per_testcase/2,
    end_per_testcase/2,
    'Can_use_multiple_databases'/1,
    'when_try_scavenge_fails_returns_negative_one'/1,
    'when_try_scavenge_skips_deleted'/1,
    'when_try_scavenge_returns_deleted_count'/1,
    'when_scavenge_fails_append_and_set_metadata_still_return'/1,
    'Can_call_initialize_repeatably'/1,
    'Can_drop_all'/1,
    'Can_check_schema'/1,
    'when_schema_version_is_missing_or_other_then_is_not_a_match'/1,
    'Can_export_database_creation_script'/1,
    expired_first_page_read_next_returns_live/1,
    expired_read_all_page_read_next_returns_live/1,
    read_all_subscription_from_zero_delivers_live/1,
    read_all_forwards_from_minus_one_is_badarg/1,
    omitted_json_metadata_reads_back_as_empty/1
]).

suite() ->
    [{timetrap, {minutes, 10}}].

all() ->
    [
        'Can_use_multiple_databases',
        'when_try_scavenge_fails_returns_negative_one',
        'when_try_scavenge_skips_deleted',
        'when_try_scavenge_returns_deleted_count',
        'when_scavenge_fails_append_and_set_metadata_still_return',
        'Can_call_initialize_repeatably',
        'Can_drop_all',
        'Can_check_schema',
        'when_schema_version_is_missing_or_other_then_is_not_a_match',
        'Can_export_database_creation_script',
        expired_first_page_read_next_returns_live,
        expired_read_all_page_read_next_returns_live,
        read_all_subscription_from_zero_delivers_live,
        read_all_forwards_from_minus_one_is_badarg,
        omitted_json_metadata_reads_back_as_empty
    ].

init_per_testcase(Case, Config) when
    Case =:= 'Can_drop_all';
    Case =:= 'Can_check_schema';
    Case =:= 'when_schema_version_is_missing_or_other_then_is_not_a_match';
    Case =:= 'when_try_scavenge_returns_deleted_count';
    Case =:= 'when_scavenge_fails_append_and_set_metadata_still_return';
    Case =:= expired_first_page_read_next_returns_live;
    Case =:= expired_read_all_page_read_next_returns_live;
    Case =:= read_all_subscription_from_zero_delivers_live;
    Case =:= read_all_forwards_from_minus_one_is_badarg;
    Case =:= omitted_json_metadata_reads_back_as_empty
->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config];
init_per_testcase(_Case, Config) ->
    Config.

end_per_testcase(_Case, Config) ->
    case proplists:get_value(fixture, Config) of
        undefined ->
            Config;
        Fixture ->
            ok = sql_stream_store_mysql_fixture:stop(Fixture),
            Config
    end.

'Can_use_multiple_databases'(_Config) ->
    ok = sql_stream_store_mysql_container:ensure_started(),
    Db1 = sql_stream_store_mysql_container:create_database(),
    Db2 = sql_stream_store_mysql_container:create_database(),
    {ok, Pid1} = start_store(Db1),
    {ok, Pid2} = start_store(Db2),
    try
        Store1 = sql_stream_store:store(sql_stream_store_mysql_store, Pid1),
        Store2 = sql_stream_store:store(sql_stream_store_mysql_store, Pid2),
        ok = sql_stream_store_mysql_store:create_schema_if_not_exists(Store1),
        ok = sql_stream_store_mysql_store:create_schema_if_not_exists(Store2),
        Messages = sql_stream_store_acceptance:messages([1, 2]),
        {ok, _} = sql_stream_store:append_to_stream(
            Store1, <<"stream-1">>, ?EXPECTED_VERSION_NO_STREAM, Messages
        ),
        {ok, _} = sql_stream_store:append_to_stream(
            Store2, <<"stream-1">>, ?EXPECTED_VERSION_NO_STREAM, Messages
        ),
        {ok, 1} = sql_stream_store:read_head_position(Store1),
        {ok, 1} = sql_stream_store:read_head_position(Store2),
        [<<"stream-1">>] = stream_ids(Store1),
        [<<"stream-1">>] = stream_ids(Store2),
        2 = message_count(Store1, <<"stream-1">>),
        2 = message_count(Store2, <<"stream-1">>),
        {ok, _} = sql_stream_store:append_to_stream(
            Store1,
            <<"only-a">>,
            ?EXPECTED_VERSION_NO_STREAM,
            sql_stream_store_acceptance:messages([3])
        ),
        {ok, _} = sql_stream_store:append_to_stream(
            Store2,
            <<"only-b">>,
            ?EXPECTED_VERSION_NO_STREAM,
            sql_stream_store_acceptance:messages([4])
        ),
        Ids1 = stream_ids(Store1),
        Ids2 = stream_ids(Store2),
        true = lists:member(<<"only-a">>, Ids1),
        false = lists:member(<<"only-b">>, Ids1),
        true = lists:member(<<"only-b">>, Ids2),
        false = lists:member(<<"only-a">>, Ids2)
    after
        dispose(Pid1),
        dispose(Pid2),
        ok = sql_stream_store_mysql_container:drop_database(Db1),
        ok = sql_stream_store_mysql_container:drop_database(Db2)
    end.

'when_try_scavenge_fails_returns_negative_one'(_Config) ->
    {Pid, Ref} = start_failing_store(),
    try
        -1 = sql_stream_store_mysql_store:try_scavenge(Pid, <<"stream-1">>),
        connected = receive
            {Ref, connected} ->
                connected
        after 0 ->
            not_connected
        end
    after
        dispose(Pid)
    end.

'when_try_scavenge_skips_deleted'(_Config) ->
    {Pid, Ref} = start_failing_store(),
    try
        -1 = sql_stream_store_mysql_store:try_scavenge(Pid, ?DELETED_STREAM_ID),
        not_connected = receive
            {Ref, connected} ->
                connected
        after 0 ->
            not_connected
        end
    after
        dispose(Pid)
    end.

'when_try_scavenge_returns_deleted_count'(Config) ->
    Fixture = proplists:get_value(fixture, Config),
    Store = maps:get(store, Fixture),
    Conn = maps:get(connection, Fixture),
    {ok, _} = sql_stream_store:append_to_stream(
        Store,
        <<"stream-1">>,
        ?EXPECTED_VERSION_NO_STREAM,
        sql_stream_store_acceptance:messages([1, 2])
    ),
    %% No max_count yet. `scavenge` returns no ids.
    0 = sql_stream_store_mysql_store:try_scavenge(Store, <<"stream-1">>),
    ok = mysql:query(
        Conn,
        <<"UPDATE streams SET max_count = 1 WHERE id_original = ?">>,
        [<<"stream-1">>]
    ),
    1 = sql_stream_store_mysql_store:try_scavenge(Store, <<"stream-1">>).

'when_scavenge_fails_append_and_set_metadata_still_return'(Config) ->
    Fixture = proplists:get_value(fixture, Config),
    Store = maps:get(store, Fixture),
    Conn = maps:get(connection, Fixture),
    ok = mysql:query(Conn, <<"DROP PROCEDURE IF EXISTS scavenge">>),
    {ok, #append_result{}} = sql_stream_store:append_to_stream(
        Store,
        <<"stream-1">>,
        ?EXPECTED_VERSION_NO_STREAM,
        sql_stream_store_acceptance:messages([1])
    ),
    {ok, #set_stream_metadata_result{}} = sql_stream_store:set_stream_metadata(
        Store,
        <<"stream-1">>,
        ?EXPECTED_VERSION_NO_STREAM,
        undefined,
        undefined,
        undefined
    ).

'Can_call_initialize_repeatably'(_Config) ->
    ok = sql_stream_store_mysql_container:ensure_started(),
    Database = sql_stream_store_mysql_container:create_database(),
    {ok, Pid} = start_store(Database),
    try
        ok = sql_stream_store_mysql_store:create_schema_if_not_exists(Pid),
        ok = sql_stream_store_mysql_store:create_schema_if_not_exists(Pid),
        {ok, #{current_version := 1, expected_version := 1, is_match := true}} =
            sql_stream_store_mysql_store:check_schema(Pid)
    after
        dispose(Pid),
        ok = sql_stream_store_mysql_container:drop_database(Database)
    end.

'Can_drop_all'(Config) ->
    Fixture = proplists:get_value(fixture, Config),
    Store = maps:get(store, Fixture),
    ok = sql_stream_store_mysql_store:drop_all(Store),
    Conn = maps:get(connection, Fixture),
    {ok, _, Rows} = mysql:query(
        Conn,
        <<"SELECT routine_name FROM information_schema.routines "
          "WHERE routine_schema = DATABASE()">>
    ),
    %% DropAll.sql does not drop these. The commented-out C# assertion
    %% that the schema is empty cannot pass without editing that script.
    Leftovers = [
        <<"read_all_backwards">>,
        <<"read_all_backwards_with_data">>,
        <<"read_all_forwards">>,
        <<"read_all_forwards_with_data">>,
        <<"read_stream_backwards">>,
        <<"read_stream_backwards_with_data">>,
        <<"read_stream_forwards">>,
        <<"read_stream_forwards_with_data">>,
        <<"read_stream_head_position">>,
        <<"read_stream_head_version">>
    ],
    Leftovers = lists:sort([name_bin(Name) || [Name] <- Rows]).

'Can_check_schema'(Config) ->
    Store = maps:get(store, proplists:get_value(fixture, Config)),
    {ok, Result} = sql_stream_store_mysql_store:check_schema(Store),
    1 = maps:get(current_version, Result),
    1 = maps:get(expected_version, Result),
    true = maps:get(is_match, Result).

'when_schema_version_is_missing_or_other_then_is_not_a_match'(Config) ->
    Fixture = proplists:get_value(fixture, Config),
    Store = maps:get(store, Fixture),
    Conn = maps:get(connection, Fixture),
    ok = mysql:query(Conn, <<"ALTER TABLE streams COMMENT = '{\"version\": 2}'">>),
    {ok, Other} = sql_stream_store_mysql_store:check_schema(Store),
    2 = maps:get(current_version, Other),
    1 = maps:get(expected_version, Other),
    false = maps:get(is_match, Other),
    ok = mysql:query(Conn, <<"ALTER TABLE streams COMMENT = '{}'">>),
    {ok, Missing} = sql_stream_store_mysql_store:check_schema(Store),
    undefined = maps:get(current_version, Missing),
    1 = maps:get(expected_version, Missing),
    false = maps:get(is_match, Missing).

'Can_export_database_creation_script'(_Config) ->
    {Pid, Ref} = start_failing_store(),
    try
        {ok, Script} = sql_stream_store_mysql_store:get_schema_creation_script(Pid),
        Expected = expected_script(),
        Script = Expected,
        nomatch = binary:match(Script, <<"__schema__">>),
        Parts = script_parts(),
        Size = lists:sum([byte_size(Part) || Part <- Parts]) + length(Parts) - 1,
        Size = byte_size(Script),
        {0, _} = binary:match(Script, <<"CREATE TABLE IF NOT EXISTS streams">>),
        {_, _} = binary:match(Script, <<"CREATE PROCEDURE set_stream_metadata">>),
        not_connected = receive
            {Ref, connected} ->
                connected
        after 0 ->
            not_connected
        end
    after
        dispose(Pid)
    end.

%% Page size is smaller than the expired prefix, so the first page is
%% empty after the filter and is not the end. `read_next` must return
%% the live message and must not read the start again.
expired_first_page_read_next_returns_live(Config) ->
    Store = store(Config),
    LiveId = aged_then_live(Config, <<"stream-1">>, 2, 100),
    assert_stream_read_next(Store, <<"stream-1">>, LiveId).

%% Same shape on read-all. Next is the last expired position plus one,
%% not the start, and one `read_next` has the live message.
expired_read_all_page_read_next_returns_live(Config) ->
    Store = store(Config),
    LiveId = aged_then_live(Config, <<"stream-1">>, 2, 100),
    assert_all_read_next(Store, LiveId).

%% Subscription page size is 10. Ten aged messages make that first page
%% empty and not the end. From-start reads position 0. The live message
%% must be delivered, and that position must not be read twice while
%% `is_end` is false and the page has no messages.
read_all_subscription_from_zero_delivers_live(Config) ->
    Store = store(Config),
    LiveId = aged_then_live(Config, <<"stream-1">>, ?SUBSCRIPTION_PAGE, 100),
    Watch = start_watch(store_pid(Store)),
    Parent = self(),
    {ok, Sub} = sql_stream_store:subscribe_to_all(
        Store,
        ?POSITION_NONE,
        fun(_Subscription, Message) -> Parent ! {msg, Message} end,
        fun(_Subscription, Reason, Error) -> Parent ! {dropped, Reason, Error} end,
        fun(IsEnd) -> Parent ! {caught_up, IsEnd} end,
        true
    ),
    try
        {ok, Pages} = wait_subscription(LiveId, 60000),
        ct:pal("read_all pages=~p", [Pages]),
        [{?POSITION_START, false, 0} | _] = Pages,
        ok = assert_no_empty_repeat(Pages)
    after
        stop_watch(Watch),
        sql_stream_store:dispose_subscription(Sub)
    end.

read_all_forwards_from_minus_one_is_badarg(Config) ->
    Store = store(Config),
    {ok, #append_result{}} = sql_stream_store:append_to_stream(
        Store,
        <<"stream-1">>,
        ?EXPECTED_VERSION_NO_STREAM,
        [sql_stream_store_acceptance:message(1)]
    ),
    {error, badarg} = sql_stream_store:read_all_forwards(Store, -1, 10, true).

%% The field is left unset, so the record value is `undefined`, not `<<>>`.
%% The stored user metadata is `""`. A later read must not be `undefined`.
omitted_json_metadata_reads_back_as_empty(Config) ->
    Store = store(Config),
    Omitted = #new_stream_message{
        message_id = message_id(1),
        type = <<"type">>,
        json_data = ?DEFAULT_JSON_DATA
    },
    undefined = Omitted#new_stream_message.json_metadata,
    {ok, #append_result{}} = sql_stream_store:append_to_stream(
        Store,
        <<"stream-1">>,
        ?EXPECTED_VERSION_NO_STREAM,
        [Omitted]
    ),
    {ok, #read_stream_page{messages = [Read]}} = sql_stream_store:read_stream_forwards(
        Store, <<"stream-1">>, ?STREAM_VERSION_START, 10, true
    ),
    <<>> = Read#stream_message.json_metadata.

start_store(Database) ->
    sql_stream_store_mysql_store:start(#{
        connect => fun() ->
            mysql:start_link(store_opts(Database))
        end
    }).

start_failing_store() ->
    Parent = self(),
    Ref = make_ref(),
    {ok, Pid} = sql_stream_store_mysql_store:start(#{
        connect => fun() ->
            Parent ! {Ref, connected},
            {error, forced}
        end
    }),
    {Pid, Ref}.

store_opts(Database) ->
    lists:keystore(
        query_timeout,
        1,
        sql_stream_store_mysql_container:connection_opts(Database),
        {query_timeout, 120000}
    ).

dispose(Pid) ->
    try sql_stream_store_mysql_store:dispose(Pid) of
        ok ->
            ok
    catch
        _:_ ->
            ok
    end.

stream_ids(Store) ->
    {ok, #list_streams_page{stream_ids = Ids}} =
        sql_stream_store:list_streams(Store, 10, undefined),
    Ids.

message_count(Store, StreamId) ->
    {ok, #read_stream_page{messages = Messages}} = sql_stream_store:read_stream_forwards(
        Store, StreamId, ?STREAM_VERSION_START, 10, true
    ),
    length(Messages).

name_bin(Bin) when is_binary(Bin) ->
    Bin;
name_bin(List) when is_list(List) ->
    list_to_binary(List).

expected_script() ->
    join_newlines(script_parts()).

script_parts() ->
    Priv = code:priv_dir(sql_stream_store_mysql),
    [begin
        {ok, Sql} = file:read_file(filename:join(Priv, Name ++ ".sql")),
        Sql
    end || Name <- sql_stream_store_mysql_schema:script_names()].

join_newlines([]) ->
    <<>>;
join_newlines([First | Rest]) ->
    lists:foldl(fun(Part, Acc) -> <<Acc/binary, "\n", Part/binary>> end, First, Rest).

store(Config) ->
    maps:get(store, proplists:get_value(fixture, Config)).

store_pid({store, sql_stream_store_mysql_store, Pid}) ->
    Pid.

message_id(Number) ->
    sql_stream_store_acceptance:message_id(Number).

append_ids(Store, StreamId, Expected, Ids) ->
    {ok, #append_result{}} = sql_stream_store:append_to_stream(
        Store,
        StreamId,
        Expected,
        sql_stream_store_acceptance:messages(Ids)
    ),
    ok.

set_max_age(Store, StreamId) ->
    {ok, #set_stream_metadata_result{}} = sql_stream_store:set_stream_metadata(
        Store,
        StreamId,
        ?EXPECTED_VERSION_ANY,
        30,
        undefined,
        <<"meta">>
    ),
    ok.

aged_then_live(Config, StreamId, ExpiredCount, LiveNumber) ->
    Store = store(Config),
    Clock = freeze(Config),
    ok = append_ids(Store, StreamId, ?EXPECTED_VERSION_NO_STREAM, lists:seq(1, ExpiredCount)),
    advance(Clock, 60),
    ok = append_ids(Store, StreamId, ?EXPECTED_VERSION_ANY, [LiveNumber]),
    ok = set_max_age(Store, StreamId),
    message_id(LiveNumber).

assert_stream_read_next(Store, StreamId, LiveId) ->
    {ok, First} = sql_stream_store:read_stream_forwards(
        Store, StreamId, ?STREAM_VERSION_START, 2, true
    ),
    ?STREAM_VERSION_START = First#read_stream_page.from_stream_version,
    false = First#read_stream_page.is_end,
    [] = First#read_stream_page.messages,
    true = First#read_stream_page.next_stream_version > ?STREAM_VERSION_START,
    {ok, Next} = sql_stream_store:read_next(First),
    NextFrom = Next#read_stream_page.from_stream_version,
    true = NextFrom =/= ?STREAM_VERSION_START,
    NextFrom = First#read_stream_page.next_stream_version,
    [Read] = Next#read_stream_page.messages,
    LiveId = Read#stream_message.message_id,
    ok.

assert_all_read_next(Store, LiveId) ->
    {ok, First} = sql_stream_store:read_all_forwards(Store, ?POSITION_START, 2, true),
    ?POSITION_START = First#read_all_page.from_position,
    false = First#read_all_page.is_end,
    [] = First#read_all_page.messages,
    true = First#read_all_page.next_position > ?POSITION_START,
    {ok, Next} = sql_stream_store:read_next(First),
    NextFrom = Next#read_all_page.from_position,
    true = NextFrom =/= ?POSITION_START,
    NextFrom = First#read_all_page.next_position,
    true = lists:any(
        fun(Message) -> Message#stream_message.message_id =:= LiveId end,
        Next#read_all_page.messages
    ),
    ok.

freeze(Config) ->
    Ref = atomics:new(1, [{signed, true}]),
    atomics:put(Ref, 1, utc_us(?AGED_T0)),
    ok = sql_stream_store_acceptance:set_utc_now(Config, fun() -> atomics:get(Ref, 1) end),
    Ref.

advance(Ref, Seconds) ->
    atomics:add(Ref, 1, Seconds * 1000000).

utc_us({{Y, M, D}, {H, Min, S}}) ->
    Seconds = calendar:datetime_to_gregorian_seconds({{Y, M, D}, {H, Min, S}}),
    Epoch = calendar:datetime_to_gregorian_seconds({{1970, 1, 1}, {0, 0, 0}}),
    (Seconds - Epoch) * 1000000.

start_watch(Pid) ->
    Parent = self(),
    Tracer = spawn_link(fun() -> watch_loop(Parent) end),
    1 = erlang:trace(Pid, true, [call, {tracer, Tracer}]),
    1 = erlang:trace_pattern(
        {sql_stream_store_mysql_store, handle_call, 3},
        [{'_', [], [{return_trace}]}],
        [local]
    ),
    {Pid, Tracer}.

stop_watch({Pid, Tracer}) ->
    erlang:trace(Pid, false, [call]),
    erlang:trace_pattern({sql_stream_store_mysql_store, handle_call, 3}, false, [local]),
    Tracer ! stop,
    ok.

watch_loop(Parent) ->
    receive
        {trace, _Pid, call, {sql_stream_store_mysql_store, handle_call, [Request, _From, _State]}} ->
            watch_return(Parent, Request),
            watch_loop(Parent);
        stop ->
            ok;
        _Other ->
            watch_loop(Parent)
    end.

watch_return(Parent, {read_all, From, _Max, forward, _Prefetch}) ->
    receive
        {trace, _Pid, return_from, {sql_stream_store_mysql_store, handle_call, 3}, Return} ->
            report_page(Parent, From, Return)
    after 30000 ->
        Parent ! {trace_timeout, From}
    end;
watch_return(_Parent, _Request) ->
    receive
        {trace, _Pid, return_from, {sql_stream_store_mysql_store, handle_call, 3}, _Return} ->
            ok
    after 30000 ->
        ok
    end.

report_page(Parent, From, {reply, {ok, #read_all_page{is_end = IsEnd, messages = Messages}}, _State}) ->
    Parent ! {page, From, IsEnd, length(Messages)};
report_page(Parent, From, Other) ->
    Parent ! {read_return, From, Other}.

wait_subscription(LiveId, Timeout) ->
    wait_subscription(LiveId, [], false, erlang:monotonic_time(millisecond) + Timeout).

wait_subscription(LiveId, Pages, SawLive, Deadline) ->
    Wait = max(0, Deadline - erlang:monotonic_time(millisecond)),
    receive
        {page, From, IsEnd, Count} ->
            Pages1 = Pages ++ [{From, IsEnd, Count}],
            ok = assert_no_empty_repeat(Pages1),
            wait_subscription(LiveId, Pages1, SawLive, Deadline);
        {msg, #stream_message{message_id = LiveId}} ->
            wait_subscription(LiveId, Pages, true, Deadline);
        {msg, _Other} ->
            wait_subscription(LiveId, Pages, SawLive, Deadline);
        {caught_up, true} when SawLive ->
            {ok, Pages};
        {caught_up, _} ->
            wait_subscription(LiveId, Pages, SawLive, Deadline);
        {dropped, Reason, Error} ->
            error({dropped, Reason, Error});
        {trace_timeout, From} ->
            error({trace_timeout, From});
        {read_return, From, Other} ->
            error({unexpected_read, From, Other})
    after Wait ->
        error({timeout, SawLive, Pages})
    end.

assert_no_empty_repeat(Pages) ->
    Empty = [From || {From, false, 0} <- Pages],
    case length(Empty) =:= length(lists:usort(Empty)) of
        true ->
            ok;
        false ->
            error({repeated_position, Empty})
    end.
