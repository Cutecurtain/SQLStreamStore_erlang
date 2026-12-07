%%%-------------------------------------------------------------------
%% @doc sql_stream_store_http top level supervisor.
%%
%% Empty. `start_link/1` of the store is not a child. Starting this
%% application must not connect.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_http_sup).

-behaviour(supervisor).

-export([start_link/0]).

-export([init/1]).

-define(SERVER, ?MODULE).

-spec start_link() -> {ok, pid()} | {error, term()}.
start_link() ->
    supervisor:start_link({local, ?SERVER}, ?MODULE, []).

init([]) ->
    SupFlags = #{
        strategy => one_for_all,
        intensity => 0,
        period => 1
    },
    {ok, {SupFlags, []}}.
