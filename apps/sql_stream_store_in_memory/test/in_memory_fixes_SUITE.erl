-module(in_memory_fixes_SUITE).

%% Fixes the shared delete suites do not cover, plus the two-message
%% `$deleted` path. Those suites never delete a message before deleting
%% the stream, never read across a hole, and never set metadata.
%% Do not skip these. Do not move them into the acceptance app.

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, groups/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    read_by_stream_version_not_list_index/1,
    delete_stream_expected_version_is_current_version/1,
    empty_stream_delete_does_not_throw/1,
    read_all_forwards_hole_returns_under_1000ms/1,
    read_all_backwards_from_hole_returns_position_0_not_2/1,
    read_all_backwards_from_end_next_is_0_not_minus_1/1,
    expected_version_idempotency_matches_by_stream_version/1,
    delete_stream_appends_user_then_metadata_to_deleted/1
]).

suite() ->
    [{timetrap, {minutes, 1}}].

all() ->
    [{group, fixes}].

groups() ->
    [{fixes, [sequence], [
        read_by_stream_version_not_list_index,
        delete_stream_expected_version_is_current_version,
        empty_stream_delete_does_not_throw,
        read_all_forwards_hole_returns_under_1000ms,
        read_all_backwards_from_hole_returns_position_0_not_2,
        read_all_backwards_from_end_next_is_0_not_minus_1,
        expected_version_idempotency_matches_by_stream_version,
        delete_stream_appends_user_then_metadata_to_deleted
    ]}].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

%% One new store per case. Stop is `ok` if the case already disposed it.
end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_in_memory_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

%% Versions 0, 1, 2. Delete version 1. A list-index read from 2 is past
%% the compacted list. A version read still returns version 2, and the
%% next backwards page from 1 returns version 0.
read_by_stream_version_not_list_index(Config) ->
    Store = store(Config),
    [First, Deleted, Third] = sql_stream_store_acceptance:messages([1, 2, 3]),
    {ok, _} = append(Store, <<"stream">>, ?EXPECTED_VERSION_NO_STREAM, [First, Deleted, Third]),
    ok = sql_stream_store:delete_message(Store, <<"stream">>, Deleted#new_stream_message.message_id),
    {ok, Forwards} = sql_stream_store:read_stream_forwards(Store, <<"stream">>, 2, 10, true),
    [Version2] = Forwards#read_stream_page.messages,
    2 = Version2#stream_message.stream_version,
    ThirdId = Third#new_stream_message.message_id,
    ThirdId = Version2#stream_message.message_id,
    {ok, Backwards} = sql_stream_store:read_stream_backwards(Store, <<"stream">>, 2, 1, true),
    [Version2Again] = Backwards#read_stream_page.messages,
    2 = Version2Again#stream_message.stream_version,
    ThirdId = Version2Again#stream_message.message_id,
    1 = Backwards#read_stream_page.next_stream_version,
    {ok, From1} = sql_stream_store:read_next(Backwards),
    [Version0] = From1#read_stream_page.messages,
    0 = Version0#stream_message.stream_version,
    FirstId = First#new_stream_message.message_id,
    FirstId = Version0#stream_message.message_id.

%% After the last message is deleted, CurrentVersion is still 2. The
%% last remaining message is version 1. Delete at 1 is wrong expected
%% version. Delete at 2 succeeds. `$deleted` has one `$stream-deleted`
%% for this id. The earlier message delete is a `$message-deleted`,
%% not a second stream-deleted.
delete_stream_expected_version_is_current_version(Config) ->
    Store = store(Config),
    Pid = pid(Store),
    [_, _, Last] = Messages = sql_stream_store_acceptance:messages([1, 2, 3]),
    {ok, _} = append(Store, <<"stream">>, ?EXPECTED_VERSION_NO_STREAM, Messages),
    ok = sql_stream_store:delete_message(Store, <<"stream">>, Last#new_stream_message.message_id),
    {ok, 2} = sql_stream_store:read_stream_head_version(Store, <<"stream">>),
    {error, wrong_expected_version} = sql_stream_store:delete_stream(Store, <<"stream">>, 1),
    true = is_process_alive(Pid),
    {ok, 2} = sql_stream_store:read_stream_head_version(Store, <<"stream">>),
    [] = stream_deleted(Store),
    ok = sql_stream_store:delete_stream(Store, <<"stream">>, 2),
    true = is_process_alive(Pid),
    [Only] = stream_deleted(Store),
    <<"$stream-deleted">> = Only#stream_message.type,
    {ok, <<"{\"StreamId\":\"stream\"}">>} = sql_stream_store:get_json_data(Only),
    {ok, Latest} = sql_stream_store:read_stream_backwards(
        Store,
        ?DELETED_STREAM_ID,
        ?STREAM_VERSION_END,
        1,
        true
    ),
    [Only] = Latest#read_stream_page.messages.

%% A fresh empty stream. Expected version 0 is not CurrentVersion (-1).
%% That is wrong expected version, no `$deleted`, and the process stays
%% up. Expected version -1 matches CurrentVersion and the delete proceeds.
empty_stream_delete_does_not_throw(Config) ->
    Store = store(Config),
    Pid = pid(Store),
    {ok, #append_result{current_version = -1}} =
        append(Store, <<"empty">>, ?EXPECTED_VERSION_ANY, []),
    {error, wrong_expected_version} = sql_stream_store:delete_stream(Store, <<"empty">>, 0),
    true = is_process_alive(Pid),
    {ok, #read_stream_page{status = stream_not_found}} =
        sql_stream_store:read_stream_forwards(Store, ?DELETED_STREAM_ID, 0, 10, true),
    {ok, #read_stream_page{status = success, messages = []}} =
        sql_stream_store:read_stream_forwards(Store, <<"empty">>, 0, 10, true),
    ok = sql_stream_store:delete_stream(Store, <<"empty">>, -1),
    true = is_process_alive(Pid),
    {ok, #read_stream_page{status = stream_not_found}} =
        sql_stream_store:read_stream_forwards(Store, <<"empty">>, 0, 10, true),
    [Only] = stream_deleted(Store),
    {ok, <<"{\"StreamId\":\"empty\"}">>} = sql_stream_store:get_json_data(Only).

%% Append and delete finish before the clock starts. The page is the
%% end, has at least two messages, and the positions are not contiguous.
%% A 3000 ms reload wait fails this match.
read_all_forwards_hole_returns_under_1000ms(Config) ->
    Store = store(Config),
    [First, Middle, Last] = sql_stream_store_acceptance:messages([1, 2, 3]),
    {ok, _} = append(Store, <<"stream">>, ?EXPECTED_VERSION_NO_STREAM, [First, Middle, Last]),
    ok = sql_stream_store:delete_message(Store, <<"stream">>, Middle#new_stream_message.message_id),
    Start = erlang:monotonic_time(millisecond),
    {ok, Page} = sql_stream_store:read_all_forwards(Store, ?POSITION_START, 100, true),
    Elapsed = erlang:monotonic_time(millisecond) - Start,
    true = Page#read_all_page.is_end,
    Messages = Page#read_all_page.messages,
    true = length(Messages) >= 2,
    Positions = [Message#stream_message.position || Message <- Messages],
    [0, 2, 3] = Positions,
    true = positions_not_contiguous(Positions),
    ct:pal("read_all_forwards_hole elapsed_ms=~p positions=~p", [Elapsed, Positions]),
    true = Elapsed < 1000.

%% Positions 0, 1, 2. Delete position 1. Backwards from 1 starts at the
%% newest position <= 1, which is 0, not the next newer position 2.
read_all_backwards_from_hole_returns_position_0_not_2(Config) ->
    Store = store(Config),
    [First, Middle, _Last] = sql_stream_store_acceptance:messages([1, 2, 3]),
    {ok, _} = append(Store, <<"stream">>, ?EXPECTED_VERSION_NO_STREAM, [First, Middle, _Last]),
    ok = sql_stream_store:delete_message(Store, <<"stream">>, Middle#new_stream_message.message_id),
    {ok, #read_all_page{
        from_position = 0,
        next_position = 0,
        is_end = true,
        direction = backward,
        messages = [Older]
    }} = sql_stream_store:read_all_backwards(Store, 1, 10, true),
    0 = Older#stream_message.position,
    FirstId = First#new_stream_message.message_id,
    FirstId = Older#stream_message.message_id.

%% A second stream holds the messages after position 0. Deleting
%% position 0 does not make the end -1. Next is 0. The page includes
%% the oldest remaining message.
read_all_backwards_from_end_next_is_0_not_minus_1(Config) ->
    Store = store(Config),
    [First] = sql_stream_store_acceptance:messages([1]),
    {ok, _} = append(Store, <<"a">>, ?EXPECTED_VERSION_NO_STREAM, [First]),
    {ok, _} = append(Store, <<"b">>, ?EXPECTED_VERSION_NO_STREAM, sql_stream_store_acceptance:messages([2, 3])),
    ok = sql_stream_store:delete_message(Store, <<"a">>, First#new_stream_message.message_id),
    {ok, Page} = sql_stream_store:read_all_backwards(Store, ?POSITION_END, 10, true),
    true = Page#read_all_page.is_end,
    0 = Page#read_all_page.next_position,
    Positions = [Message#stream_message.position || Message <- Page#read_all_page.messages],
    1 = lists:last(Positions),
    true = lists:member(1, Positions).

%% Delete version 1, then append at expected version 1 the id stored at
%% version 2. The C# index is past the list. This match is by
%% StreamVersion: success, nothing written, version still 2, and the
%% deleted message stays gone.
expected_version_idempotency_matches_by_stream_version(Config) ->
    Store = store(Config),
    [_, Deleted, Version2] = sql_stream_store_acceptance:messages([1, 2, 3]),
    {ok, _} = append(Store, <<"stream">>, ?EXPECTED_VERSION_NO_STREAM, sql_stream_store_acceptance:messages([1, 2, 3])),
    ok = sql_stream_store:delete_message(Store, <<"stream">>, Deleted#new_stream_message.message_id),
    {ok, Head} = sql_stream_store:read_head_position(Store),
    {ok, #append_result{current_version = 2}} = append(Store, <<"stream">>, 1, [Version2]),
    {ok, Head} = sql_stream_store:read_head_position(Store),
    {ok, 2} = sql_stream_store:read_stream_head_version(Store, <<"stream">>),
    {ok, Page} = sql_stream_store:read_stream_forwards(Store, <<"stream">>, 0, 10, true),
    2 = length(Page#read_stream_page.messages),
    DeletedId = Deleted#new_stream_message.message_id,
    false = lists:any(
        fun(Message) -> Message#stream_message.message_id =:= DeletedId end,
        Page#read_stream_page.messages
    ),
    Version2Id = Version2#new_stream_message.message_id,
    [_, Kept] = Page#read_stream_page.messages,
    2 = Kept#stream_message.stream_version,
    Version2Id = Kept#stream_message.message_id.

%% Metadata is created by the internal append, not set-metadata and not
%% the public `$` guard. Public append of `$$` ++ id is still rejected.
%% After the user stream is deleted, `$deleted` is the user id, then
%% `$$` ++ id.
delete_stream_appends_user_then_metadata_to_deleted(Config) ->
    Store = store(Config),
    UserId = <<"user">>,
    MetaId = <<"$$", UserId/binary>>,
    [UserMessage] = sql_stream_store_acceptance:messages([1]),
    {ok, #append_result{current_version = 0}} =
        append(Store, UserId, ?EXPECTED_VERSION_NO_STREAM, [UserMessage]),
    Meta = sql_stream_store_acceptance:message(9),
    {error, {badarg, stream_id}} =
        sql_stream_store:append_to_stream(Store, MetaId, ?EXPECTED_VERSION_ANY, [Meta]),
    {ok, #read_stream_page{status = stream_not_found}} =
        sql_stream_store:read_stream_forwards(Store, MetaId, 0, 1, true),
    {store, sql_stream_store_in_memory_store, Pid} = Store,
    {error, {badarg, stream_id}} =
        sql_stream_store_in_memory_store:append_dollar_stream(
            Pid,
            UserId,
            ?EXPECTED_VERSION_ANY,
            [Meta]
        ),
    {ok, 0} = sql_stream_store:read_stream_head_version(Store, UserId),
    {ok, _} = sql_stream_store_in_memory_store:append_dollar_stream(
        Pid,
        MetaId,
        ?EXPECTED_VERSION_ANY,
        [Meta]
    ),
    {ok, #read_stream_page{status = success, messages = [StoredMeta]}} =
        sql_stream_store:read_stream_forwards(Store, MetaId, 0, 1, true),
    MetaId = StoredMeta#stream_message.stream_id,
    ok = sql_stream_store:delete_stream(Store, UserId, 0),
    {ok, #read_stream_page{status = stream_not_found}} =
        sql_stream_store:read_stream_forwards(Store, MetaId, 0, 1, true),
    {ok, Page} = sql_stream_store:read_stream_forwards(Store, ?DELETED_STREAM_ID, 0, 10, true),
    [First, Second] = Page#read_stream_page.messages,
    <<"$stream-deleted">> = First#stream_message.type,
    <<"$stream-deleted">> = Second#stream_message.type,
    {ok, <<"{\"StreamId\":\"user\"}">>} = sql_stream_store:get_json_data(First),
    {ok, <<"{\"StreamId\":\"$$user\"}">>} = sql_stream_store:get_json_data(Second).

store(Config) ->
    maps:get(store, proplists:get_value(fixture, Config)).

pid({store, sql_stream_store_in_memory_store, Pid}) ->
    Pid.

append(Store, StreamId, Expected, Messages) ->
    sql_stream_store:append_to_stream(Store, StreamId, Expected, Messages).

stream_deleted(Store) ->
    {ok, Page} = sql_stream_store:read_stream_forwards(Store, ?DELETED_STREAM_ID, 0, 10, true),
    [
        Message
     || Message <- Page#read_stream_page.messages,
        Message#stream_message.type =:= ?STREAM_DELETED_TYPE
    ].

positions_not_contiguous([Left, Right | _]) when Right =/= Left + 1 ->
    true;
positions_not_contiguous([_ | Rest]) ->
    positions_not_contiguous(Rest);
positions_not_contiguous(_) ->
    false.
