%%%-------------------------------------------------------------------
%% @doc sql_stream_store_in_memory top level supervisor.
%%
%% `one_for_one`. Store and notifier pools are `simple_one_for_one`.
%% Each template lists its callback module. Starting this application
%% does not create a store.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_in_memory_sup).

-behaviour(supervisor).

-export([start_link/0, init/1, start_pool/2]).

-define(SERVER, ?MODULE).
-define(STORE_SUP, sql_stream_store_in_memory_store_sup).
-define(NOTIFIER_SUP, sql_stream_store_in_memory_notifier_sup).

start_link() ->
    supervisor:start_link({local, ?SERVER}, ?MODULE, app).

start_pool(Name, Kind) ->
    supervisor:start_link({local, Name}, ?MODULE, Kind).

init(app) ->
    ok = sql_stream_store_lifecycle:ensure_table(sql_stream_store_in_memory_store:disposed_table()),
    Flags = #{strategy => one_for_one, intensity => 10, period => 10},
    {ok, {Flags, [
        pool(?STORE_SUP, store),
        pool(?NOTIFIER_SUP, notifier)
    ]}};
init(store) ->
    worker_pool(sql_stream_store_in_memory_store);
init(notifier) ->
    worker_pool(sql_stream_store_in_memory_notifier).

pool(Name, Kind) ->
    #{
        id => Name,
        start => {?MODULE, start_pool, [Name, Kind]},
        restart => permanent,
        shutdown => infinity,
        type => supervisor,
        modules => [?MODULE]
    }.

worker_pool(Callback) ->
    Flags = #{strategy => simple_one_for_one, intensity => 10, period => 10},
    Child = #{
        id => Callback,
        start => {Callback, start_link, []},
        restart => temporary,
        shutdown => 5000,
        type => worker,
        modules => [Callback]
    },
    {ok, {Flags, [Child]}}.
