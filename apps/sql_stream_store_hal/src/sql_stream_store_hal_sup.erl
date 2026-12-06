%%%-------------------------------------------------------------------
%% @doc sql_stream_store_hal top level supervisor.
%%
%% Empty. `start_link/2` binds the listener. It is not a child.
%% Starting this application must not listen.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_sup).

-behaviour(supervisor).

-export([start_link/0]).

-export([init/1]).

-define(SERVER, ?MODULE).

start_link() ->
    supervisor:start_link({local, ?SERVER}, ?MODULE, []).

init([]) ->
    SupFlags = #{
        strategy => one_for_all,
        intensity => 0,
        period => 1
    },
    ChildSpecs = [],
    {ok, {SupFlags, ChildSpecs}}.
