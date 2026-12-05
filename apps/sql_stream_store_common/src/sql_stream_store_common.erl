%%%-------------------------------------------------------------------
%% @doc sql_stream_store_common public API
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_common).

-behaviour(application).

-export([start/2, stop/1]).

start(_StartType, _StartArgs) ->
    sql_stream_store_common_sup:start_link().

stop(_State) ->
    ok.
