%%%-------------------------------------------------------------------
%% @doc sql_stream_store_mssql public API
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_mssql).

-behaviour(application).

-export([start/2, stop/1]).

start(_StartType, _StartArgs) ->
    sql_stream_store_mssql_sup:start_link().

stop(_State) ->
    ok.
