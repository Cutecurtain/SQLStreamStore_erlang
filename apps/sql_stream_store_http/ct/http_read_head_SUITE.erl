%%%-------------------------------------------------------------------
%% @doc Read-head wrappers. Assertions stay in the acceptance module.
%%
%% `all/0` is this module's arity-1 exports. There are no percent rows
%% and no commented-out skips in this group.
%% @end
%%%-------------------------------------------------------------------

-module(http_read_head_SUITE).

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    'Given_empty_store_when_get_head_position_Then_should_be_minus_one'/1,
    'Given_store_with_empty_stream_when_get_head_position_Then_should_be_minus_one'/1,
    'Given_store_with_messages_then_can_get_head_position'/1,
    'Given_no_stream_when_get_head_position_then_returns_expected_result'/1,
    'Given_no_stream_when_get_head_version_then_returns_expected_result'/1,
    'Given_empty_stream_when_get_head_position_then_returns_expected_result'/1,
    'Given_empty_stream_when_get_head_version_then_returns_expected_result'/1,
    'Given_filled_stream_when_get_head_position_then_returns_expected_result'/1,
    'Given_filled_stream_when_get_head_version_then_returns_expected_result'/1
]).

-define(WRAP(Name),
Name(Config) ->
    sql_stream_store_acceptance_read_head:Name(Config)).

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

?WRAP('Given_empty_store_when_get_head_position_Then_should_be_minus_one').
?WRAP('Given_store_with_empty_stream_when_get_head_position_Then_should_be_minus_one').
?WRAP('Given_store_with_messages_then_can_get_head_position').
?WRAP('Given_no_stream_when_get_head_position_then_returns_expected_result').
?WRAP('Given_no_stream_when_get_head_version_then_returns_expected_result').
?WRAP('Given_empty_stream_when_get_head_position_then_returns_expected_result').
?WRAP('Given_empty_stream_when_get_head_version_then_returns_expected_result').
?WRAP('Given_filled_stream_when_get_head_position_then_returns_expected_result').
?WRAP('Given_filled_stream_when_get_head_version_then_returns_expected_result').
