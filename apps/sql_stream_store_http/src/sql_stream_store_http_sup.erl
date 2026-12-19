%%%-------------------------------------------------------------------
%% @doc sql_stream_store_http top level supervisor.
%%
%% `one_for_one`. Store and fanout pools are `simple_one_for_one`.
%% Each template lists its callback module. Starting this application
%% does not connect.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_http_sup).

-behaviour(supervisor).

-export([start_link/0, init/1, start_pool/2]).

-define(SERVER, ?MODULE).
-define(STORE_SUP, sql_stream_store_http_store_sup).
-define(FANOUT_SUP, sql_stream_store_http_fanout_sup).

start_link() ->
    supervisor:start_link({local, ?SERVER}, ?MODULE, app).

start_pool(Name, Kind) ->
    supervisor:start_link({local, Name}, ?MODULE, Kind).

init(app) ->
    ok = sql_stream_store_lifecycle:ensure_table(sql_stream_store_http_store:disposed_table()),
    Flags = #{strategy => one_for_one, intensity => 10, period => 10},
    {ok, {Flags, [
        pool(?STORE_SUP, store),
        pool(?FANOUT_SUP, fanout)
    ]}};
init(store) ->
    worker_pool(sql_stream_store_http_store, boot);
init(fanout) ->
    worker_pool(sql_stream_store_http_fanout, start_link).

pool(Name, Kind) ->
    #{
        id => Name,
        start => {?MODULE, start_pool, [Name, Kind]},
        restart => permanent,
        shutdown => infinity,
        type => supervisor,
        modules => [?MODULE]
    }.

%% Public `start_link/1` is the caller's entry. The pool calls `boot/1`
%% so the two do not recurse. `modules` is the callback, not the
%% public name when they differ. Here they are the same module.
worker_pool(Callback, StartFun) ->
    Flags = #{strategy => simple_one_for_one, intensity => 10, period => 10},
    Child = #{
        id => Callback,
        start => {Callback, StartFun, []},
        restart => temporary,
        shutdown => 5000,
        type => worker,
        modules => [Callback]
    },
    {ok, {Flags, [Child]}}.
