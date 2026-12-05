%%%-------------------------------------------------------------------
%% @doc Dispose acceptance cases from AcceptanceTests.cs.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_acceptance_lifecycle).

-export([
    all/0,
    'When_dispose_and_read_then_should_throw'/1,
    'Can_dispose_more_than_once'/1
]).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

all() ->
    [
        'When_dispose_and_read_then_should_throw',
        'Can_dispose_more_than_once'
    ].

'When_dispose_and_read_then_should_throw'(Config) ->
    Store = sql_stream_store_acceptance:store(Config),
    ok = sql_stream_store:dispose(Store),
    {error, disposed} = sql_stream_store:read_all_forwards(Store, ?POSITION_START, 10, true).

'Can_dispose_more_than_once'(Config) ->
    Store = sql_stream_store_acceptance:store(Config),
    ok = sql_stream_store:dispose(Store),
    ok = sql_stream_store:dispose(Store).
