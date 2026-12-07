%%%-------------------------------------------------------------------
%% @doc List-streams wrappers. Assertions stay in the acceptance module.
%%
%% The percent rows are not exported and not skipped. A wrapper that
%% called them and returned `{skip, _}` would still be those rows.
%% `all/0` is this module's arity-1 exports, not
%% `sql_stream_store_acceptance_list_streams:all/0`.
%%
%% The `__slash` and `__stream` rows stay. A slash prefix round-trips
%% as the raw title.
%% @end
%%%-------------------------------------------------------------------

-module(http_list_streams_SUITE).

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    'Can_list_streams__stream'/1,
    'Can_list_streams__slash'/1,
    'Can_list_streams_starting_with__stream'/1,
    'Can_list_streams_starting_with__slash'/1,
    'Can_list_streams_ending_with__stream'/1,
    'Can_list_streams_ending_with__slash'/1,
    'When_list_streams_after_deletion_empty_results_should_not_be_returned'/1
]).

-define(WRAP(Name),
Name(Config) ->
    sql_stream_store_acceptance_list_streams:Name(Config)).

suite() ->
    [{timetrap, {seconds, 60}}].

%% Arity 1 is a test. `module_info/1` is not. The percent names are
%% not exports, so they are not in this list.
all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_http_fixture:start(),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_http_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

?WRAP('Can_list_streams__stream').
?WRAP('Can_list_streams__slash').
?WRAP('Can_list_streams_starting_with__stream').
?WRAP('Can_list_streams_starting_with__slash').
?WRAP('Can_list_streams_ending_with__stream').
?WRAP('Can_list_streams_ending_with__slash').
?WRAP('When_list_streams_after_deletion_empty_results_should_not_be_returned').
