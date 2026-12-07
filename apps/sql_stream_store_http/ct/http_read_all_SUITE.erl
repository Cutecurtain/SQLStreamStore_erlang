%%%-------------------------------------------------------------------
%% @doc Read-all wrappers. Assertions stay in the acceptance module.
%%
%% Percent-id rows are not exported and not skipped. `all/0` is this
%% module's arity-1 exports, not the acceptance `all/0`.
%%
%% The commented-out prefetch tests are wrapped. They return the skip
%% tuple the acceptance module already returns. The deleted-stream
%% prefetch case is not one of those skips. It must pass.
%% @end
%%%-------------------------------------------------------------------

-module(http_read_all_SUITE).

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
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
    'When_read_all_backwards_with_url_encodable_stream__slash'/1
]).

-define(WRAP(Name),
Name(Config) ->
    sql_stream_store_acceptance_read_all:Name(Config)).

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

?WRAP('Can_read_all_forwards').
?WRAP('Can_read_all_forwards_without_prefetch').
?WRAP('When_read_without_prefetch_and_stream_is_deleted_then_GetJsonData_should_return_null').
?WRAP('Can_read_all_backwards').
?WRAP('Can_read_all_backwards_without_prefetch').
?WRAP('When_read_all_forwards__seed_3_from_0_max_3').
?WRAP('When_read_all_forwards__seed_3_from_0_max_4').
?WRAP('When_read_all_forwards__seed_3_from_0_max_2').
?WRAP('When_read_all_forwards__seed_3_from_1_max_2').
?WRAP('When_read_all_forwards__seed_3_from_2_max_1').
?WRAP('When_read_all_forwards__seed_3_from_3_max_1').
?WRAP('When_read_all_backwards__seed_3_from_end_max_1').
?WRAP('When_read_all_backwards__seed_3_from_2_max_1').
?WRAP('When_read_all_backwards__seed_3_from_1_max_1').
?WRAP('When_read_all_backwards__seed_3_from_0_max_1').
?WRAP('When_read_all_backwards__seed_3_from_end_max_3').
?WRAP('When_read_all_backwards__seed_3_from_end_max_4').
?WRAP('When_read_all_backwards__seed_0_from_end_max_1').
?WRAP('When_read_all_forwards_with_url_encodable_stream__slash').
?WRAP('When_read_all_backwards_with_url_encodable_stream__slash').
