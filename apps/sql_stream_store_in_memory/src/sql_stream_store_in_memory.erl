%%%-------------------------------------------------------------------
%% @doc sql_stream_store_in_memory public API
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_in_memory).

-behaviour(application).

-export([start/2, stop/1]).

start(_StartType, _StartArgs) ->
    sql_stream_store_in_memory_sup:start_link().

stop(_State) ->
    ok.
