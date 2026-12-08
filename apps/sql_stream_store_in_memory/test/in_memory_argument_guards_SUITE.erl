-module(in_memory_argument_guards_SUITE).

%% Phase 7. Public reads reject a bad start or count before a page is
%% built. A user append stores omitted metadata as empty. Not an
%% acceptance wrapper. Do not move these into the acceptance app.

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, groups/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    forwards_start_below_0_is_badarg/1,
    backwards_start_below_end_is_badarg/1,
    backwards_end_sentinel_still_reads/1,
    max_count_below_1_is_badarg/1,
    omitted_user_metadata_is_empty/1,
    deletion_and_metadata_messages_keep_undefined_metadata/1
]).

suite() ->
    [{timetrap, {minutes, 1}}].

all() ->
    [{group, argument_guards}].

groups() ->
    [{argument_guards, [sequence], [
        forwards_start_below_0_is_badarg,
        backwards_start_below_end_is_badarg,
        backwards_end_sentinel_still_reads,
        max_count_below_1_is_badarg,
        omitted_user_metadata_is_empty,
        deletion_and_metadata_messages_keep_undefined_metadata
    ]}].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_in_memory_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

%% -1 is not a forwards start. An empty store must not come back as an
%% empty page, and a store that has messages must not come back as the
%% whole log. The messages stay readable from 0.
forwards_start_below_0_is_badarg(Config) ->
    Store = store(Config),
    {error, badarg} = read_stream(Store, <<"missing">>, -1, 10, forward),
    {error, badarg} = read_all(Store, -1, 10, forward),
    {error, badarg} = read_stream(Store, <<"missing">>, -2, 1, forward),
    {error, badarg} = read_all(Store, -2, 1, forward),
    [First, Second] = append_two(Store, <<"stream">>),
    {error, badarg} = read_stream(Store, <<"stream">>, -1, 10, forward),
    {error, badarg} = read_all(Store, -1, 10, forward),
    {ok, StreamPage} = read_stream(Store, <<"stream">>, 0, 10, forward),
    [GotFirst, GotSecond] = StreamPage#read_stream_page.messages,
    First = GotFirst#stream_message.message_id,
    Second = GotSecond#stream_message.message_id,
    {ok, AllPage} = read_all(Store, 0, 10, forward),
    2 = length(AllPage#read_all_page.messages).

%% Below the end sentinel is not a page. -2 must not become an empty
%% page of messages at or before that version.
backwards_start_below_end_is_badarg(Config) ->
    Store = store(Config),
    {error, badarg} = read_stream(Store, <<"missing">>, -2, 10, backward),
    {error, badarg} = read_all(Store, -2, 10, backward),
    [_First, Second] = append_two(Store, <<"stream">>),
    {error, badarg} = read_stream(Store, <<"stream">>, -2, 10, backward),
    {error, badarg} = read_all(Store, -2, 10, backward),
    {ok, Page} = read_stream(Store, <<"stream">>, ?STREAM_VERSION_END, 1, backward),
    [Newest] = Page#read_stream_page.messages,
    Second = Newest#stream_message.message_id.

%% -1 stays the end. A missing stream is not found, not badarg. An
%% empty all-stream is the empty page from 0, not an error.
backwards_end_sentinel_still_reads(Config) ->
    Store = store(Config),
    {ok, #read_stream_page{status = stream_not_found}} =
        read_stream(Store, <<"missing">>, ?STREAM_VERSION_END, 1, backward),
    {ok, #read_all_page{
        from_position = 0,
        next_position = 0,
        is_end = true,
        direction = backward,
        messages = []
    }} = read_all(Store, ?POSITION_END, 1, backward),
    [_First, Second] = append_two(Store, <<"stream">>),
    {ok, StreamPage} = read_stream(Store, <<"stream">>, -1, 1, backward),
    [Newest] = StreamPage#read_stream_page.messages,
    Second = Newest#stream_message.message_id,
    1 = Newest#stream_message.stream_version,
    {ok, AllPage} = read_all(Store, -1, 1, backward),
    [Head] = AllPage#read_all_page.messages,
    Second = Head#stream_message.message_id.

%% 0 and -1 are not page sizes. -1 must not be treated as "the rest"
%% by the list take. A count of 1 still returns one message.
max_count_below_1_is_badarg(Config) ->
    Store = store(Config),
    [First, _Second] = append_two(Store, <<"stream">>),
    {error, badarg} = read_stream(Store, <<"stream">>, 0, 0, forward),
    {error, badarg} = read_stream(Store, <<"stream">>, 0, -1, forward),
    {error, badarg} = read_stream(Store, <<"stream">>, -1, 0, backward),
    {error, badarg} = read_stream(Store, <<"stream">>, -1, -1, backward),
    {error, badarg} = read_all(Store, 0, 0, forward),
    {error, badarg} = read_all(Store, 0, -1, forward),
    {error, badarg} = read_all(Store, -1, 0, backward),
    {error, badarg} = read_all(Store, -1, -1, backward),
    {ok, Page} = read_stream(Store, <<"stream">>, 0, 1, forward),
    [Only] = Page#read_stream_page.messages,
    First = Only#stream_message.message_id,
    {ok, AllPage} = read_all(Store, 0, 1, forward),
    [AllOnly] = AllPage#read_all_page.messages,
    First = AllOnly#stream_message.message_id.

%% Omitted and null metadata are "". A provided value, including an
%% explicit empty binary, is stored as given.
omitted_user_metadata_is_empty(Config) ->
    Store = store(Config),
    Omitted = user_message(1, undefined),
    Null = user_message(2, null),
    Empty = user_message(3, <<>>),
    Given = user_message(4, ?DEFAULT_JSON_METADATA),
    {ok, _} = sql_stream_store:append_to_stream(
        Store,
        <<"user">>,
        ?EXPECTED_VERSION_NO_STREAM,
        [Omitted, Null, Empty, Given]
    ),
    {ok, Page} = read_stream(Store, <<"user">>, 0, 10, forward),
    [First, Second, Third, Fourth] = Page#read_stream_page.messages,
    <<>> = First#stream_message.json_metadata,
    <<>> = Second#stream_message.json_metadata,
    <<>> = Third#stream_message.json_metadata,
    ?DEFAULT_JSON_METADATA = Fourth#stream_message.json_metadata,
    <<"{\"n\":1}">> = First#stream_message.json_data.

%% Deletion JSON and the metadata message are not user payloads. Their
%% json_metadata stays undefined, and the JSON body is unchanged.
deletion_and_metadata_messages_keep_undefined_metadata(Config) ->
    ct:pal("which json=~p store=~p path=~p", [
        code:which(sql_stream_store_json),
        code:which(sql_stream_store),
        code:get_path()
    ]),
    Store = store(Config),
    MessageId = sql_stream_store_acceptance:message_id(1),
    User = #new_stream_message{
        message_id = MessageId,
        type = <<"type">>,
        json_data = <<"{\"n\":1}">>
    },
    {ok, _} = sql_stream_store:append_to_stream(
        Store,
        <<"user">>,
        ?EXPECTED_VERSION_NO_STREAM,
        [User]
    ),
    ok = sql_stream_store:delete_message(Store, <<"user">>, MessageId),
    {ok, DeletedPage} = read_stream(Store, ?DELETED_STREAM_ID, 0, 10, forward),
    [Deleted] = DeletedPage#read_stream_page.messages,
    <<"$message-deleted">> = Deleted#stream_message.type,
    undefined = Deleted#stream_message.json_metadata,
    {ok, <<"{\"StreamId\":\"user\",\"MessageId\":\"00000000-0000-0000-0000-000000000001\"}">>} =
        sql_stream_store:get_json_data(Deleted),
    {ok, _} = sql_stream_store:set_stream_metadata(
        Store,
        <<"user">>,
        ?EXPECTED_VERSION_ANY,
        60,
        10,
        <<"{\"a\":1}">>
    ),
    {ok, MetaPage} = read_stream(Store, <<"$$user">>, 0, 1, forward),
    [Meta] = MetaPage#read_stream_page.messages,
    <<"$stream-metadata">> = Meta#stream_message.type,
    undefined = Meta#stream_message.json_metadata,
    {ok, <<"{\"StreamId\":\"user\",\"MaxAge\":60,\"MaxCount\":10,\"MetaJson\":\"{\\\"a\\\":1}\"}">>} =
        sql_stream_store:get_json_data(Meta),
    ok = sql_stream_store:delete_stream(Store, <<"user">>, 0),
    {ok, StreamDeleted} = read_stream(Store, ?DELETED_STREAM_ID, 0, 10, forward),
    [MessageDeleted, UserDeleted, MetaDeleted] = StreamDeleted#read_stream_page.messages,
    undefined = UserDeleted#stream_message.json_metadata,
    undefined = MetaDeleted#stream_message.json_metadata,
    <<"$stream-deleted">> = UserDeleted#stream_message.type,
    <<"$stream-deleted">> = MetaDeleted#stream_message.type,
    {ok, <<"{\"StreamId\":\"user\"}">>} = sql_stream_store:get_json_data(UserDeleted),
    {ok, <<"{\"StreamId\":\"$$user\"}">>} = sql_stream_store:get_json_data(MetaDeleted),
    <<"$message-deleted">> = MessageDeleted#stream_message.type.

store(Config) ->
    maps:get(store, proplists:get_value(fixture, Config)).

append_two(Store, StreamId) ->
    [First, Second] = sql_stream_store_acceptance:messages([1, 2]),
    {ok, _} = sql_stream_store:append_to_stream(
        Store,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [First, Second]
    ),
    [First#new_stream_message.message_id, Second#new_stream_message.message_id].

user_message(Number, Metadata) ->
    #new_stream_message{
        message_id = sql_stream_store_acceptance:message_id(Number),
        type = <<"type">>,
        json_data = <<"{\"n\":", (integer_to_binary(Number))/binary, "}">>,
        json_metadata = Metadata
    }.

read_stream(Store, StreamId, From, MaxCount, forward) ->
    sql_stream_store:read_stream_forwards(Store, StreamId, From, MaxCount, true);
read_stream(Store, StreamId, From, MaxCount, backward) ->
    sql_stream_store:read_stream_backwards(Store, StreamId, From, MaxCount, true).

read_all(Store, From, MaxCount, forward) ->
    sql_stream_store:read_all_forwards(Store, From, MaxCount, true);
read_all(Store, From, MaxCount, backward) ->
    sql_stream_store:read_all_backwards(Store, From, MaxCount, true).
