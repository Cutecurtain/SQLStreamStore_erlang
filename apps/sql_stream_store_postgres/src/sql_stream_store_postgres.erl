%%%-------------------------------------------------------------------
%% @doc sql_stream_store_postgres public API
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_postgres).

-behaviour(application).

-export([start/2, stop/1]).

start(_StartType, _StartArgs) ->
    sql_stream_store_postgres_sup:start_link().

stop(_State) ->
    ok.

%% internal functions
