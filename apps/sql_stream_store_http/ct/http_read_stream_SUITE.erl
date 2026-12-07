%%%-------------------------------------------------------------------
%% @doc Read-stream wrappers. Assertions stay in the acceptance module.
%%
%% Percent-id rows are not exported and not skipped. A wrapper that
%% called them and returned `{skip, _}` would still be those rows.
%% `all/0` is this module's arity-1 exports, not
%% `sql_stream_store_acceptance_read:all/0`.
%%
%% The commented-out prefetch tests are wrapped. They return the skip
%% tuple the acceptance module already returns. Do not invent a new
%% reason. Do not omit them.
%% @end
%%%-------------------------------------------------------------------

-module(http_read_stream_SUITE).

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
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
    'When_read_stream_backwards_with_url_encodable_stream__slash'/1
]).

-define(WRAP(Name),
Name(Config) ->
    sql_stream_store_acceptance_read:Name(Config)).

suite() ->
    [{timetrap, {seconds, 60}}].

all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_http_fixture:start(),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_http_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

?WRAP('Can_read_streams_forwards_with_prefetch__stream_1_start_2').
?WRAP('Can_read_streams_forwards_with_prefetch__not_exist').
?WRAP('Can_read_streams_forwards_with_prefetch__stream_2_from_1').
?WRAP('Can_read_streams_forwards_without_prefetch').
?WRAP('Can_read_whole_stream_forwards_without_prefetch').
?WRAP('Can_read_next_page_past_end_of_stream').
?WRAP('Can_read_all_messages').
?WRAP('Can_read_streams_backwards_with_prefetch__end_1').
?WRAP('Can_read_streams_backwards_with_prefetch__end_2').
?WRAP('Can_read_streams_backwards_with_prefetch__end_4').
?WRAP('Can_read_streams_backwards_without_prefetch').
?WRAP('Can_read_stream_backwards_without_prefetch').
?WRAP('Can_read_empty_stream_backwards__prefetch').
?WRAP('Can_read_empty_stream_backwards__no_prefetch').
?WRAP('Can_read_empty_stream_forwards__prefetch').
?WRAP('Can_read_empty_stream_forwards__no_prefetch').
?WRAP('When_read_non_exist_stream_forwards_then_should_get_StreamNotFound').
?WRAP('When_read_non_exist_stream_backwards_then_should_get_StreamNotFound').
?WRAP('When_read_deleted_stream_forwards_then_should_get_StreamNotFound').
?WRAP('When_read_deleted_stream_backwards_then_should_get_StreamNotFound').
?WRAP('Can_read_stream_backwards_starting_past_end_of_stream__0').
?WRAP('Can_read_stream_backwards_starting_past_end_of_stream__1').
?WRAP('When_read_stream_forwards_with_url_encodable_stream__slash').
?WRAP('When_read_stream_backwards_with_url_encodable_stream__slash').
