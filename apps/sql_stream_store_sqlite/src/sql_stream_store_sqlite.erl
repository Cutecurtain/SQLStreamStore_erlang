%%%-------------------------------------------------------------------
%% @doc sql_stream_store_sqlite public API
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_sqlite).

-behaviour(application).

-export([start/2, stop/1]).

start(_StartType, _StartArgs) ->
    sql_stream_store_sqlite_sup:start_link().

stop(_State) ->
    ok.
