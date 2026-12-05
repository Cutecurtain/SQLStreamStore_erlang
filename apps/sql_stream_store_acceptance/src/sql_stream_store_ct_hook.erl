%%%-------------------------------------------------------------------
%% @doc Common Test hook that injects `store_factory` into suite config.
%%
%% The store suite sets the factory, the same way `CreateFixture` does.
%% Suites do not know which store they are running against.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_ct_hook).

-export([init/2, pre_init_per_suite/3, terminate/1]).

init(_Id, Opts) ->
    {ok, #{store_factory => proplists:get_value(store_factory, Opts)}}.

pre_init_per_suite(_Suite, Config, #{store_factory := Factory} = State) ->
    {[{store_factory, Factory} | proplists:delete(store_factory, Config)], State}.

terminate(_State) ->
    ok.
