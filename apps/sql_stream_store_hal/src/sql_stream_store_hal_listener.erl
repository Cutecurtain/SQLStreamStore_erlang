%%%-------------------------------------------------------------------
%% @doc One Cowboy listener for one store.
%%
%% Child of the HAL supervisor. Two `start_link` calls do not share a
%% store. `stop/1` closes the listener and does not dispose the store.
%% Disposing the store does not stop this process.
%%
%% The index is built once in `init` and stored. It is not rebuilt.
%% The bound port is not put in the handler state. Links must not
%% see it.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_listener).

-behaviour(gen_server).

-export([start_link/2, stop/1, port/1]).

-export([init/1, handle_call/3, handle_cast/2, handle_info/2, terminate/2, code_change/3]).

-spec start_link(sql_stream_store:store(), map()) -> {ok, pid()} | {error, term()}.
start_link({store, Module, _State} = Store, Options) when is_atom(Module), is_map(Options) ->
    gen_server:start_link(?MODULE, {Store, Options}, []).

-spec stop(pid()) -> ok | {error, term()}.
stop(Pid) when is_pid(Pid) ->
    gen_server:stop(Pid).

-spec port(pid()) -> inet:port_number().
port(Pid) when is_pid(Pid) ->
    gen_server:call(Pid, port).

init({Store, Options}) ->
    Normalized = normalize(Options),
    Index = sql_stream_store_hal_index:build(Store, Normalized),
    %% Derived once. A later append must not rebuild provider or versions.
    IndexBody = sql_stream_store_hal_index:response_body(Index),
    Ref = {sql_stream_store_hal, self()},
    Dispatch = cowboy_router:compile([
        {'_', [
            {"/[...]", sql_stream_store_hal_handler, #{
                store => Store,
                index => Index,
                index_body => IndexBody,
                use_canonical_urls => maps:get(use_canonical_urls, Normalized)
            }}
        ]}
    ]),
    Transport = [
        {ip, {127, 0, 0, 1}},
        {port, maps:get(port, Normalized)}
    ],
    Proto = #{env => #{dispatch => Dispatch}},
    %% Not `cowboy:start_clear`. That protocol 501s TRACE before the
    %% handler. `sql_stream_store_hal_clear` is still `cowboy_http`.
    case start_clear(Ref, Transport, Proto) of
        {ok, _} ->
            {ok, #{
                ref => Ref,
                port => ranch:get_port(Ref),
                store => Store,
                index => Index,
                index_body => IndexBody,
                options => Normalized
            }};
        {error, Reason} ->
            {stop, Reason}
    end.

handle_call(port, _From, #{port := Port} = State) ->
    {reply, Port, State}.

handle_cast(_Msg, State) ->
    {noreply, State}.

handle_info(_Info, State) ->
    {noreply, State}.

terminate(_Reason, #{ref := Ref}) ->
    _ = cowboy:stop_listener(Ref),
    ok;
terminate(_Reason, _State) ->
    ok.

code_change(_OldVsn, State, _Extra) ->
    {ok, State}.

start_clear(Ref, TransOpts0, ProtoOpts0) ->
    TransOpts1 = ranch:normalize_opts(TransOpts0),
    {TransOpts, ConnectionType} = connection_type(TransOpts1),
    ProtoOpts = ProtoOpts0#{connection_type => ConnectionType},
    ranch:start_listener(Ref, ranch_tcp, TransOpts, sql_stream_store_hal_clear, ProtoOpts).

connection_type(#{connection_type := Type} = Opts) ->
    {Opts, Type};
connection_type(Opts) ->
    {Opts#{connection_type => supervisor}, supervisor}.

normalize(Options) ->
    #{
        use_canonical_urls => maps:get(use_canonical_urls, Options, true),
        provider => maps:get(provider, Options, undefined),
        server_name => maps:get(server_name, Options, <<"Server">>),
        server_version => maps:get(server_version, Options, <<"unknown">>),
        stream_store_version => maps:get(stream_store_version, Options, <<"unknown">>),
        port => maps:get(port, Options, 0)
    }.
