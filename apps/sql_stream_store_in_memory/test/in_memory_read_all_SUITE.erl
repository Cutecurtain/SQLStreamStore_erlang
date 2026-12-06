-module(in_memory_read_all_SUITE).

-export([suite/0, all/0, groups/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    'Can_read_all_forwards'/1,
    'Can_read_all_forwards_without_prefetch'/1,
    'When_read_without_prefetch_and_stream_is_deleted_then_GetJsonData_should_return_null'/1,
    'Can_read_all_backwards'/1,
    'Can_read_all_backwards_without_prefetch'/1,
    'When_read_all_forwards__seed_3_from_0_max_3'/1,
    'When_read_all_forwards__seed_3_from_0_max_4'/1,
    'When_read_all_forwards__seed_3_from_0_max_2'/1,
    'When_read_all_forwards__seed_3_from_1_max_2'/1,
    'When_read_all_forwards__seed_3_from_2_max_1'/1,
    'When_read_all_forwards__seed_3_from_3_max_1'/1,
    'When_read_all_backwards__seed_3_from_end_max_1'/1,
    'When_read_all_backwards__seed_3_from_2_max_1'/1,
    'When_read_all_backwards__seed_3_from_1_max_1'/1,
    'When_read_all_backwards__seed_3_from_0_max_1'/1,
    'When_read_all_backwards__seed_3_from_end_max_3'/1,
    'When_read_all_backwards__seed_3_from_end_max_4'/1,
    'When_read_all_backwards__seed_0_from_end_max_1'/1,
    'When_read_all_forwards_with_url_encodable_stream__slash'/1,
    'When_read_all_forwards_with_url_encodable_stream__percent'/1,
    'When_read_all_backwards_with_url_encodable_stream__slash'/1,
    'When_read_all_backwards_with_url_encodable_stream__percent'/1
]).

suite() ->
    [{timetrap, {minutes, 5}}].

all() ->
    [{group, read_all}].

groups() ->
    [{read_all, [sequence], sql_stream_store_acceptance_read_all:all()}].

init_per_testcase(Case, Config) ->
    case lists:member(Case, sql_stream_store_acceptance_read_all:skipped()) of
        true ->
            {skip, "Commented out in C# AcceptanceTests.ReadAll.cs"};
        false ->
            {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
            [{fixture, Fixture} | Config]
    end.

%% Stop must succeed when the case already disposed the store, and when
%% a skipped case never started one.
end_per_testcase(_Case, Config) ->
    case proplists:get_value(fixture, Config) of
        undefined ->
            Config;
        Fixture ->
            ok = sql_stream_store_in_memory_fixture:stop(Fixture),
            Config
    end.

'Can_read_all_forwards'(Config) ->
    sql_stream_store_acceptance_read_all:'Can_read_all_forwards'(Config).

'Can_read_all_forwards_without_prefetch'(Config) ->
    sql_stream_store_acceptance_read_all:'Can_read_all_forwards_without_prefetch'(Config).

'When_read_without_prefetch_and_stream_is_deleted_then_GetJsonData_should_return_null'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_without_prefetch_and_stream_is_deleted_then_GetJsonData_should_return_null'(Config).

'Can_read_all_backwards'(Config) ->
    sql_stream_store_acceptance_read_all:'Can_read_all_backwards'(Config).

'Can_read_all_backwards_without_prefetch'(Config) ->
    sql_stream_store_acceptance_read_all:'Can_read_all_backwards_without_prefetch'(Config).

'When_read_all_forwards__seed_3_from_0_max_3'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_forwards__seed_3_from_0_max_3'(Config).

'When_read_all_forwards__seed_3_from_0_max_4'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_forwards__seed_3_from_0_max_4'(Config).

'When_read_all_forwards__seed_3_from_0_max_2'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_forwards__seed_3_from_0_max_2'(Config).

'When_read_all_forwards__seed_3_from_1_max_2'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_forwards__seed_3_from_1_max_2'(Config).

'When_read_all_forwards__seed_3_from_2_max_1'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_forwards__seed_3_from_2_max_1'(Config).

'When_read_all_forwards__seed_3_from_3_max_1'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_forwards__seed_3_from_3_max_1'(Config).

'When_read_all_backwards__seed_3_from_end_max_1'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_backwards__seed_3_from_end_max_1'(Config).

'When_read_all_backwards__seed_3_from_2_max_1'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_backwards__seed_3_from_2_max_1'(Config).

'When_read_all_backwards__seed_3_from_1_max_1'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_backwards__seed_3_from_1_max_1'(Config).

'When_read_all_backwards__seed_3_from_0_max_1'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_backwards__seed_3_from_0_max_1'(Config).

'When_read_all_backwards__seed_3_from_end_max_3'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_backwards__seed_3_from_end_max_3'(Config).

'When_read_all_backwards__seed_3_from_end_max_4'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_backwards__seed_3_from_end_max_4'(Config).

'When_read_all_backwards__seed_0_from_end_max_1'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_backwards__seed_0_from_end_max_1'(Config).

'When_read_all_forwards_with_url_encodable_stream__slash'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_forwards_with_url_encodable_stream__slash'(Config).

'When_read_all_forwards_with_url_encodable_stream__percent'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_forwards_with_url_encodable_stream__percent'(Config).

'When_read_all_backwards_with_url_encodable_stream__slash'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_backwards_with_url_encodable_stream__slash'(Config).

'When_read_all_backwards_with_url_encodable_stream__percent'(Config) ->
    sql_stream_store_acceptance_read_all:'When_read_all_backwards_with_url_encodable_stream__percent'(Config).
