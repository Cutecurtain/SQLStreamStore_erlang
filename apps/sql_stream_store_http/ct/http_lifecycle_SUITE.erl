%%%-------------------------------------------------------------------
%% @doc Lifecycle wrappers. Assertions stay in the acceptance module.
%%
%% Dispose of the client is `ok` twice. A read after dispose is
%% `{error, disposed}` and does not open a socket.
%% @end
%%%-------------------------------------------------------------------

-module(http_lifecycle_SUITE).

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    'When_dispose_and_read_then_should_throw'/1,
    'Can_dispose_more_than_once'/1
]).

-define(WRAP(Name),
Name(Config) ->
    sql_stream_store_acceptance_lifecycle:Name(Config)).

suite() ->
    [{timetrap, {minutes, 5}}].

all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info].

init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_http_fixture:start(),
    [{fixture, Fixture} | Config].

end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_http_fixture:stop(proplists:get_value(fixture, Config)),
    Config.

?WRAP('When_dispose_and_read_then_should_throw').
?WRAP('Can_dispose_more_than_once').
