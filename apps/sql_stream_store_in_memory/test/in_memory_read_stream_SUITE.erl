-module(in_memory_read_stream_SUITE).

-export([suite/0, all/0, groups/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    'Can_read_streams_forwards_with_prefetch__stream_1_start_2'/1,
    'Can_read_streams_forwards_with_prefetch__not_exist'/1,
    'Can_read_streams_forwards_with_prefetch__stream_2_from_1'/1,
    'Can_read_streams_forwards_without_prefetch'/1,
    'Can_read_whole_stream_forwards_without_prefetch'/1,
    'Can_read_next_page_past_end_of_stream'/1,
    'Can_read_all_messages'/1,
    'Can_read_streams_backwards_with_prefetch__end_1'/1,
    'Can_read_streams_backwards_with_prefetch__end_2'/1,
    'Can_read_streams_backwards_with_prefetch__end_4'/1,
    'Can_read_streams_backwards_without_prefetch'/1,
    'Can_read_stream_backwards_without_prefetch'/1,
    'Can_read_empty_stream_backwards__prefetch'/1,
    'Can_read_empty_stream_backwards__no_prefetch'/1,
    'Can_read_empty_stream_forwards__prefetch'/1,
    'Can_read_empty_stream_forwards__no_prefetch'/1,
    'When_read_non_exist_stream_forwards_then_should_get_StreamNotFound'/1,
    'When_read_non_exist_stream_backwards_then_should_get_StreamNotFound'/1,
    'When_read_deleted_stream_forwards_then_should_get_StreamNotFound'/1,
    'When_read_deleted_stream_backwards_then_should_get_StreamNotFound'/1,
    'Can_read_stream_backwards_starting_past_end_of_stream__0'/1,
    'Can_read_stream_backwards_starting_past_end_of_stream__1'/1,
    'When_read_stream_forwards_with_url_encodable_stream__slash'/1,
    'When_read_stream_forwards_with_url_encodable_stream__percent'/1,
    'When_read_stream_backwards_with_url_encodable_stream__slash'/1,
    'When_read_stream_backwards_with_url_encodable_stream__percent'/1
]).

suite() ->
    [{timetrap, {minutes, 5}}].

all() ->
    [{group, read_stream}].

groups() ->
    [{read_stream, [sequence], sql_stream_store_acceptance_read:all()}].

init_per_testcase(Case, Config) ->
    case lists:member(Case, sql_stream_store_acceptance_read:skipped()) of
        true ->
            {skip, "Commented out in C# AcceptanceTests.ReadStream.cs"};
        false ->
            {ok, Fixture} = sql_stream_store_ct:start_fixture(Config),
            [{fixture, Fixture} | Config]
    end.

end_per_testcase(_Case, Config) ->
    case proplists:get_value(fixture, Config) of
        undefined ->
            Config;
        Fixture ->
            ok = sql_stream_store_in_memory_fixture:stop(Fixture),
            Config
    end.

'Can_read_streams_forwards_with_prefetch__stream_1_start_2'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_streams_forwards_with_prefetch__stream_1_start_2'(Config).

'Can_read_streams_forwards_with_prefetch__not_exist'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_streams_forwards_with_prefetch__not_exist'(Config).

'Can_read_streams_forwards_with_prefetch__stream_2_from_1'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_streams_forwards_with_prefetch__stream_2_from_1'(Config).

'Can_read_streams_forwards_without_prefetch'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_streams_forwards_without_prefetch'(Config).

'Can_read_whole_stream_forwards_without_prefetch'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_whole_stream_forwards_without_prefetch'(Config).

'Can_read_next_page_past_end_of_stream'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_next_page_past_end_of_stream'(Config).

'Can_read_all_messages'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_all_messages'(Config).

'Can_read_streams_backwards_with_prefetch__end_1'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_streams_backwards_with_prefetch__end_1'(Config).

'Can_read_streams_backwards_with_prefetch__end_2'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_streams_backwards_with_prefetch__end_2'(Config).

'Can_read_streams_backwards_with_prefetch__end_4'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_streams_backwards_with_prefetch__end_4'(Config).

'Can_read_streams_backwards_without_prefetch'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_streams_backwards_without_prefetch'(Config).

'Can_read_stream_backwards_without_prefetch'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_stream_backwards_without_prefetch'(Config).

'Can_read_empty_stream_backwards__prefetch'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_empty_stream_backwards__prefetch'(Config).

'Can_read_empty_stream_backwards__no_prefetch'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_empty_stream_backwards__no_prefetch'(Config).

'Can_read_empty_stream_forwards__prefetch'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_empty_stream_forwards__prefetch'(Config).

'Can_read_empty_stream_forwards__no_prefetch'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_empty_stream_forwards__no_prefetch'(Config).

'When_read_non_exist_stream_forwards_then_should_get_StreamNotFound'(Config) ->
    sql_stream_store_acceptance_read:'When_read_non_exist_stream_forwards_then_should_get_StreamNotFound'(Config).

'When_read_non_exist_stream_backwards_then_should_get_StreamNotFound'(Config) ->
    sql_stream_store_acceptance_read:'When_read_non_exist_stream_backwards_then_should_get_StreamNotFound'(Config).

'When_read_deleted_stream_forwards_then_should_get_StreamNotFound'(Config) ->
    sql_stream_store_acceptance_read:'When_read_deleted_stream_forwards_then_should_get_StreamNotFound'(Config).

'When_read_deleted_stream_backwards_then_should_get_StreamNotFound'(Config) ->
    sql_stream_store_acceptance_read:'When_read_deleted_stream_backwards_then_should_get_StreamNotFound'(Config).

'Can_read_stream_backwards_starting_past_end_of_stream__0'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_stream_backwards_starting_past_end_of_stream__0'(Config).

'Can_read_stream_backwards_starting_past_end_of_stream__1'(Config) ->
    sql_stream_store_acceptance_read:'Can_read_stream_backwards_starting_past_end_of_stream__1'(Config).

'When_read_stream_forwards_with_url_encodable_stream__slash'(Config) ->
    sql_stream_store_acceptance_read:'When_read_stream_forwards_with_url_encodable_stream__slash'(Config).

'When_read_stream_forwards_with_url_encodable_stream__percent'(Config) ->
    sql_stream_store_acceptance_read:'When_read_stream_forwards_with_url_encodable_stream__percent'(Config).

'When_read_stream_backwards_with_url_encodable_stream__slash'(Config) ->
    sql_stream_store_acceptance_read:'When_read_stream_backwards_with_url_encodable_stream__slash'(Config).

'When_read_stream_backwards_with_url_encodable_stream__percent'(Config) ->
    sql_stream_store_acceptance_read:'When_read_stream_backwards_with_url_encodable_stream__percent'(Config).

