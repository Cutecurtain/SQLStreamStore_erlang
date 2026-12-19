%%%-------------------------------------------------------------------
%% @doc sql_stream_store_common top level supervisor.
%%
%% `one_for_one` pools. Each pool is `simple_one_for_one` and its
%% template lists the callback module. Starting this application does
%% not start a subscription or a notifier.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_common_sup).

-behaviour(supervisor).

-export([start_link/0, init/1, start_pool/2]).

-define(SERVER, ?MODULE).
-define(SUB_SUP, sql_stream_store_subscription_sup).
-define(NOTIFIER_SUP, sql_stream_store_notifier_sup).

start_link() ->
    supervisor:start_link({local, ?SERVER}, ?MODULE, app).

start_pool(Name, Kind) ->
    supervisor:start_link({local, Name}, ?MODULE, Kind).

init(app) ->
    Flags = #{strategy => one_for_one, intensity => 10, period => 10},
    {ok, {Flags, [
        pool(?SUB_SUP, subscription),
        pool(?NOTIFIER_SUP, notifier)
    ]}};
init(subscription) ->
    worker_pool(sql_stream_store_subscription);
init(notifier) ->
    worker_pool(sql_stream_store_notifier).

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
