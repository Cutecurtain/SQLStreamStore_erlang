%%%-------------------------------------------------------------------
%% @doc sql_stream_store_in_memory top level supervisor.
%%
%% Empty. The fixture starts the store process. It is not a child.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_in_memory_sup).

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
