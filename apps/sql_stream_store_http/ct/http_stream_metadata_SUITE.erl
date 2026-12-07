%%%-------------------------------------------------------------------
%% @doc Stream-metadata wrappers. Assertions stay in the acceptance module.
%%
%% The percent row is not exported and not skipped. A wrapper that
%% called it and returned `{skip, _}` would still be that row.
%% `all/0` is this module's arity-1 exports, not
%% `sql_stream_store_acceptance_stream_metadata:all/0`.
%%
%% The `__slash` and `__stream` rows stay. `$deleted` is a normal id.
%% @end
%%%-------------------------------------------------------------------

-module(http_stream_metadata_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    'When_get_non_existent_metadata_then_meta_stream_version_should_be_negative'/1,
    'Can_set_and_get_stream_metadata_for_non_existent_stream__no_stream'/1,
    'Can_set_and_get_stream_metadata_for_non_existent_stream__any'/1,
    'Can_set_stream_metadata_for_non_existent_stream_and_append_with_expected_version_nostream'/1,
    'Can_set_stream_metadata_for_non_existent_stream_and_append_with_expected_version_any'/1,
    'Can_set_and_get_stream_metadata_after_stream_is_created__stream'/1,
    'Can_set_and_get_stream_metadata_after_stream_is_created__slash'/1,
    'When_delete_stream_with_metadata_then_meta_data_stream_is_deleted'/1,
    'When_set_metadata_with_same_data_then_should_handle_idempotently'/1,
    'Can_set_deleted_stream_metadata'/1,
    set_metadata_expected_version_minus_4_is_badarg_and_does_not_connect/1,
    set_metadata_meta_word_is_badarg_and_does_not_connect/1
]).

-define(WRAP(Name),
Name(Config) ->
    sql_stream_store_acceptance_stream_metadata:Name(Config)).

suite() ->
    [{timetrap, {seconds, 60}}].

%% Arity 1 is a test. `module_info/1` is not. The percent name is not
%% an export, so it is not in this list.
all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_http_fixture:start(),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_http_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

?WRAP('When_get_non_existent_metadata_then_meta_stream_version_should_be_negative').
?WRAP('Can_set_and_get_stream_metadata_for_non_existent_stream__no_stream').
?WRAP('Can_set_and_get_stream_metadata_for_non_existent_stream__any').
?WRAP('Can_set_stream_metadata_for_non_existent_stream_and_append_with_expected_version_nostream').
?WRAP('Can_set_stream_metadata_for_non_existent_stream_and_append_with_expected_version_any').
?WRAP('Can_set_and_get_stream_metadata_after_stream_is_created__stream').
?WRAP('Can_set_and_get_stream_metadata_after_stream_is_created__slash').
?WRAP('When_delete_stream_with_metadata_then_meta_data_stream_is_deleted').
?WRAP('When_set_metadata_with_same_data_then_should_handle_idempotently').
?WRAP('Can_set_deleted_stream_metadata').

%% `-4` is below no-stream. C# sends it and HAL returns 400. The client
%% rejects it before a socket. The stripper count is the proof. The
%% metadata version stays `-1`.
set_metadata_expected_version_minus_4_is_badarg_and_does_not_connect(Config) ->
    reject_set(Config, -4, undefined).

%% `<<"meta">>` is not a JSON object. Do not POST it and let HAL 400.
%% The stripper count does not grow.
set_metadata_meta_word_is_badarg_and_does_not_connect(Config) ->
    reject_set(Config, ?EXPECTED_VERSION_ANY, <<"meta">>).

reject_set(Config, Expected, Meta) ->
    Fixture = proplists:get_value(fixture, Config),
    Client = maps:get(store, Fixture),
    InMemory = maps:get(in_memory, Fixture),
    StreamId = <<"stream-1">>,
    {ok, _} = sql_stream_store:append_to_stream(
        InMemory,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [sql_stream_store_acceptance:message(1)]
    ),
    {StreamId, -1, undefined, undefined, undefined} = Before = metadata_snapshot(InMemory, StreamId),
    Count = sql_stream_store_http_fixture:stripper_count(Fixture),
    {error, badarg} = sql_stream_store:set_stream_metadata(Client, StreamId, Expected, 30, 2, Meta),
    Count = sql_stream_store_http_fixture:stripper_count(Fixture),
    Before = metadata_snapshot(InMemory, StreamId).

metadata_snapshot(Store, StreamId) ->
    {ok, #stream_metadata{
        stream_id = Id,
        metadata_stream_version = Version,
        max_age = MaxAge,
        max_count = MaxCount,
        metadata_json = Json
    }} = sql_stream_store:get_stream_metadata(Store, StreamId),
    {Id, Version, MaxAge, MaxCount, Json}.
