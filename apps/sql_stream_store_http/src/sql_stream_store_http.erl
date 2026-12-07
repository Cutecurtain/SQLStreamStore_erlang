%%%-------------------------------------------------------------------
%% @doc HTTP client application.
%%
%% Starts an empty supervisor. Does not connect, bind, or start a
%% notifier. `rebar3 shell` must not open a socket.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_http).

-behaviour(application).

-export([start/2, stop/1]).

-spec start(application:start_type(), term()) -> {ok, pid()} | {error, term()}.
start(_StartType, _StartArgs) ->
    sql_stream_store_http_sup:start_link().

-spec stop(term()) -> ok.
stop(_State) ->
    ok.
