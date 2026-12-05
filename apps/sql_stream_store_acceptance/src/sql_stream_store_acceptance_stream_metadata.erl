%%%-------------------------------------------------------------------
%% @doc Stream-metadata acceptance cases. One function per live C# Fact
%% or Theory row in AcceptanceTests.StreamMetadata.cs.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_acceptance_stream_metadata).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([all/0]).
-export([
    'When_get_non_existent_metadata_then_meta_stream_version_should_be_negative'/1,
    'Can_set_and_get_stream_metadata_for_non_existent_stream__no_stream'/1,
    'Can_set_and_get_stream_metadata_for_non_existent_stream__any'/1,
    'Can_set_stream_metadata_for_non_existent_stream_and_append_with_expected_version_nostream'/1,
    'Can_set_stream_metadata_for_non_existent_stream_and_append_with_expected_version_any'/1,
    'Can_set_and_get_stream_metadata_after_stream_is_created__stream'/1,
    'Can_set_and_get_stream_metadata_after_stream_is_created__slash'/1,
    'Can_set_and_get_stream_metadata_after_stream_is_created__percent'/1,
    'When_delete_stream_with_metadata_then_meta_data_stream_is_deleted'/1,
    'When_set_metadata_with_same_data_then_should_handle_idempotently'/1,
    'Can_set_deleted_stream_metadata'/1
]).

-define(A, sql_stream_store_acceptance).
-define(DEFAULT_META, <<"{ \"meta\": \"meta\" }">>).

all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info, Name =/= all].

'When_get_non_existent_metadata_then_meta_stream_version_should_be_negative'(Config) ->
    {ok, Meta} = ?A:get_metadata(Config, "stream-1"),
    <<"stream-1">> = Meta#stream_metadata.stream_id,
    undefined = Meta#stream_metadata.max_age,
    true = Meta#stream_metadata.metadata_stream_version < 0,
    undefined = Meta#stream_metadata.max_count,
    undefined = Meta#stream_metadata.metadata_json.

'Can_set_and_get_stream_metadata_for_non_existent_stream__no_stream'(Config) ->
    set_and_get_non_existent(Config, ?EXPECTED_VERSION_NO_STREAM).

'Can_set_and_get_stream_metadata_for_non_existent_stream__any'(Config) ->
    set_and_get_non_existent(Config, ?EXPECTED_VERSION_ANY).

'Can_set_stream_metadata_for_non_existent_stream_and_append_with_expected_version_nostream'(Config) ->
    set_then_append(Config, ?EXPECTED_VERSION_NO_STREAM).

'Can_set_stream_metadata_for_non_existent_stream_and_append_with_expected_version_any'(Config) ->
    set_then_append(Config, ?EXPECTED_VERSION_ANY).

'Can_set_and_get_stream_metadata_after_stream_is_created__stream'(Config) ->
    set_and_get_after_create(Config, "stream").

'Can_set_and_get_stream_metadata_after_stream_is_created__slash'(Config) ->
    set_and_get_after_create(Config, "stream/1").

'Can_set_and_get_stream_metadata_after_stream_is_created__percent'(Config) ->
    set_and_get_after_create(Config, "stream%1").

'When_delete_stream_with_metadata_then_meta_data_stream_is_deleted'(Config) ->
    StreamId = <<"059846C3-6701-45E9-A72A-20986539D4D3">>,
    {ok, _} = ?A:append(Config, StreamId, ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3])),
    {ok, _} = ?A:set_metadata(Config, StreamId, ?EXPECTED_VERSION_ANY, undefined, 3, ?DEFAULT_META),
    ok = sql_stream_store:delete_stream(?A:store(Config), StreamId, ?EXPECTED_VERSION_ANY),
    {ok, Page} = ?A:read_all_forwards(Config, ?POSITION_START, 10),
    Deleted = [
        Message
        || Message <- Page#read_all_page.messages,
           Message#stream_message.type =:= ?STREAM_DELETED_TYPE
    ],
    2 = length(Deleted),
    [First, Second] = Deleted,
    assert_deleted_stream(First, StreamId),
    assert_deleted_stream(Second, <<"$$", StreamId/binary>>).

'When_set_metadata_with_same_data_then_should_handle_idempotently'(Config) ->
    {ok, _} = ?A:set_metadata(Config, "stream-1", ?EXPECTED_VERSION_ANY, 30, 2, ?DEFAULT_META),
    {ok, _} = ?A:set_metadata(Config, "stream-1", ?EXPECTED_VERSION_ANY, 30, 2, ?DEFAULT_META),
    {ok, Meta} = ?A:get_metadata(Config, "stream-1"),
    0 = Meta#stream_metadata.metadata_stream_version.

'Can_set_deleted_stream_metadata'(Config) ->
    {ok, _} = ?A:set_metadata(Config, "$deleted", ?EXPECTED_VERSION_ANY, 30, 2, undefined),
    {ok, Meta} = ?A:get_metadata(Config, "$deleted"),
    0 = Meta#stream_metadata.metadata_stream_version,
    30 = Meta#stream_metadata.max_age,
    2 = Meta#stream_metadata.max_count,
    undefined = Meta#stream_metadata.metadata_json.

set_and_get_non_existent(Config, ExpectedVersion) ->
    {ok, _} = ?A:set_metadata(Config, "stream-1", ExpectedVersion, 2, 3, ?DEFAULT_META),
    assert_set(Config, "stream-1", 2, 3, ?DEFAULT_META).

set_then_append(Config, ExpectedVersion) ->
    {ok, _} = ?A:set_metadata(Config, "stream-1", ?EXPECTED_VERSION_ANY, 20, 10, undefined),
    {ok, _} = ?A:append(Config, "stream-1", ExpectedVersion, ?A:messages([1])).

set_and_get_after_create(Config, StreamId) ->
    {ok, _} = ?A:append(Config, StreamId, ?EXPECTED_VERSION_NO_STREAM, ?A:messages([1, 2, 3, 4])),
    {ok, _} = ?A:set_metadata(Config, StreamId, ?EXPECTED_VERSION_ANY, 2, 3, ?DEFAULT_META),
    assert_set(Config, StreamId, 2, 3, ?DEFAULT_META).

assert_set(Config, StreamId, MaxAge, MaxCount, Json) ->
    {ok, Meta} = ?A:get_metadata(Config, StreamId),
    true = Meta#stream_metadata.stream_id =:= ?A:to_bin(StreamId),
    MaxAge = Meta#stream_metadata.max_age,
    0 = Meta#stream_metadata.metadata_stream_version,
    MaxCount = Meta#stream_metadata.max_count,
    true = json:decode(Meta#stream_metadata.metadata_json) =:= json:decode(Json).

assert_deleted_stream(Message, StreamId) ->
    {ok, Json} = sql_stream_store:get_json_data(Message),
    #{<<"StreamId">> := StreamId} = json:decode(Json).
