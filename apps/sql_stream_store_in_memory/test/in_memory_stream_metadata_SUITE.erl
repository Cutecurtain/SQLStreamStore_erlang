-module(in_memory_stream_metadata_SUITE).

-export([suite/0, all/0, groups/0, init_per_testcase/2, end_per_testcase/2]).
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

suite() ->
    [{timetrap, {minutes, 5}}].

all() ->
    [{group, stream_metadata}].

groups() ->
    [{stream_metadata, [sequence], sql_stream_store_acceptance_stream_metadata:all()}].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
    [{fixture, Fixture} | Config].

%% Stop is `ok` if the case already disposed the store.
end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_in_memory_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

'When_get_non_existent_metadata_then_meta_stream_version_should_be_negative'(Config) ->
    sql_stream_store_acceptance_stream_metadata:'When_get_non_existent_metadata_then_meta_stream_version_should_be_negative'(Config).

'Can_set_and_get_stream_metadata_for_non_existent_stream__no_stream'(Config) ->
    sql_stream_store_acceptance_stream_metadata:'Can_set_and_get_stream_metadata_for_non_existent_stream__no_stream'(Config).

'Can_set_and_get_stream_metadata_for_non_existent_stream__any'(Config) ->
    sql_stream_store_acceptance_stream_metadata:'Can_set_and_get_stream_metadata_for_non_existent_stream__any'(Config).

'Can_set_stream_metadata_for_non_existent_stream_and_append_with_expected_version_nostream'(Config) ->
    sql_stream_store_acceptance_stream_metadata:'Can_set_stream_metadata_for_non_existent_stream_and_append_with_expected_version_nostream'(Config).

'Can_set_stream_metadata_for_non_existent_stream_and_append_with_expected_version_any'(Config) ->
    sql_stream_store_acceptance_stream_metadata:'Can_set_stream_metadata_for_non_existent_stream_and_append_with_expected_version_any'(Config).

'Can_set_and_get_stream_metadata_after_stream_is_created__stream'(Config) ->
    sql_stream_store_acceptance_stream_metadata:'Can_set_and_get_stream_metadata_after_stream_is_created__stream'(Config).

'Can_set_and_get_stream_metadata_after_stream_is_created__slash'(Config) ->
    sql_stream_store_acceptance_stream_metadata:'Can_set_and_get_stream_metadata_after_stream_is_created__slash'(Config).

'Can_set_and_get_stream_metadata_after_stream_is_created__percent'(Config) ->
    sql_stream_store_acceptance_stream_metadata:'Can_set_and_get_stream_metadata_after_stream_is_created__percent'(Config).

'When_delete_stream_with_metadata_then_meta_data_stream_is_deleted'(Config) ->
    sql_stream_store_acceptance_stream_metadata:'When_delete_stream_with_metadata_then_meta_data_stream_is_deleted'(Config).

'When_set_metadata_with_same_data_then_should_handle_idempotently'(Config) ->
    sql_stream_store_acceptance_stream_metadata:'When_set_metadata_with_same_data_then_should_handle_idempotently'(Config).

'Can_set_deleted_stream_metadata'(Config) ->
    sql_stream_store_acceptance_stream_metadata:'Can_set_deleted_stream_metadata'(Config).
