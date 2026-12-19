%%%-------------------------------------------------------------------
%% @doc Phase 0. Listener start, store isolation, and the 308 spike.
%%
%% One new in-memory store and one listener on port 0 per testcase.
%% Does not use `sql_stream_store_ct_hook` and does not set
%% `store_factory`. The root hook may inject a factory. Ignore it.
%% If a request hits Postgres, stop.
%% @end
%%%-------------------------------------------------------------------

-module(hal_listener_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    listener_is_hal_and_store_is_in_memory/1,
    start_link_on_port_0_returns_a_port/1,
    two_listeners_do_not_share_a_store/1,
    stopping_the_listener_does_not_dispose_the_store/1,
    disposing_the_store_does_not_stop_the_listener/1,
    second_dispose_is_ok/1,
    redirect_308_location_stays_relative/1,
    client_reads_content_length_body/1,
    application_supervisor_does_not_bind_a_port/1,
    unknown_module_provider_does_not_throw/1,
    index_provider_map/1
]).

suite() ->
    [{timetrap, {seconds, 30}}].

all() ->
    [
        listener_is_hal_and_store_is_in_memory,
        start_link_on_port_0_returns_a_port,
        two_listeners_do_not_share_a_store,
        stopping_the_listener_does_not_dispose_the_store,
        disposing_the_store_does_not_stop_the_listener,
        second_dispose_is_ok,
        redirect_308_location_stays_relative,
        client_reads_content_length_body,
        application_supervisor_does_not_bind_a_port,
        unknown_module_provider_does_not_throw,
        index_provider_map
    ].

init_per_testcase(_Case, Config) ->
    Store = start_store(),
    {ok, Listener} = sql_stream_store_hal:start_link(Store, #{}),
    [{store, Store}, {listener, Listener} | Config].

%% Stop the listener first. Then dispose the store. A second dispose,
%% including one the case already did, is ok. Do not kill the listener
%% to dispose the store.
end_per_testcase(_Case, Config) ->
    stop_listener(proplists:get_value(listener, Config)),
    dispose_store(proplists:get_value(store, Config)),
    Config.

listener_is_hal_and_store_is_in_memory(Config) ->
    Store = store(Config),
    {store, sql_stream_store_in_memory_store, StorePid} = Store,
    true = is_pid(StorePid),
    true = is_process_alive(StorePid),
    Listener = listener(Config),
    true = is_process_alive(Listener),
    Port = sql_stream_store_hal:port(Listener),
    ct:pal("store=~p listener=~p port=~p injected_factory=~p", [
        Store,
        Listener,
        Port,
        proplists:get_value(store_factory, Config)
    ]),
    true = is_integer(Port),
    true = Port > 0,
    {ok, 308, Headers, <<>>} = sql_stream_store_hal_client:get(Port, spike_path()),
    assert_relative_location(Headers, Port),
    {ok, #append_result{current_version = 0}} = append(Store, <<"hal-smoke">>),
    {ok, #read_stream_page{status = success, messages = [Read]}} =
        sql_stream_store:read_stream_forwards(Store, <<"hal-smoke">>, 0, 10, false),
    <<"hal-smoke">> = Read#stream_message.stream_id.

start_link_on_port_0_returns_a_port(Config) ->
    Port = sql_stream_store_hal:port(listener(Config)),
    true = is_integer(Port),
    true = Port > 0,
    {ok, Sock} = gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, false}], 1000),
    ok = gen_tcp:close(Sock).

two_listeners_do_not_share_a_store(Config) ->
    Store1 = store(Config),
    Listener1 = listener(Config),
    Port1 = sql_stream_store_hal:port(Listener1),
    Store2 = start_store(),
    {ok, Listener2} = sql_stream_store_hal:start_link(Store2, #{port => 0}),
    try
        {store, sql_stream_store_in_memory_store, Pid1} = Store1,
        {store, sql_stream_store_in_memory_store, Pid2} = Store2,
        true = Pid1 =/= Pid2,
        true = Listener1 =/= Listener2,
        Port2 = sql_stream_store_hal:port(Listener2),
        true = Port1 =/= Port2,
        {ok, #append_result{}} = append(Store1, <<"only-first">>),
        {ok, #read_stream_page{status = stream_not_found, messages = []}} =
            sql_stream_store:read_stream_forwards(Store2, <<"only-first">>, 0, 10, false),
        {ok, #read_stream_page{status = success, messages = [_]}} =
            sql_stream_store:read_stream_forwards(Store1, <<"only-first">>, 0, 10, false),
        {ok, 308, _, <<>>} = sql_stream_store_hal_client:get(Port1, spike_path()),
        {ok, 308, _, <<>>} = sql_stream_store_hal_client:get(Port2, spike_path())
    after
        ok = sql_stream_store_hal:stop(Listener2),
        ok = sql_stream_store:dispose(Store2)
    end,
    true = is_process_alive(store_pid(Store1)),
    {ok, #read_stream_page{status = success}} =
        sql_stream_store:read_stream_forwards(Store1, <<"only-first">>, 0, 10, false).

stopping_the_listener_does_not_dispose_the_store(Config) ->
    Store = store(Config),
    Listener = listener(Config),
    Port = sql_stream_store_hal:port(Listener),
    {ok, #append_result{}} = append(Store, <<"still-here">>),
    ok = sql_stream_store_hal:stop(Listener),
    false = is_process_alive(Listener),
    true = is_process_alive(store_pid(Store)),
    %% The port is not serving. `econnrefused` is the closed port.
    %% `econnreset` is the same close, when the SYN meets the socket
    %% that is going away. Either is not a listener. The read below is
    %% the proof stop did not dispose the store.
    ok = assert_not_serving(Port),
    {ok, #read_stream_page{status = success, messages = [Read]}} =
        sql_stream_store:read_stream_forwards(Store, <<"still-here">>, 0, 10, false),
    <<"still-here">> = Read#stream_message.stream_id.

disposing_the_store_does_not_stop_the_listener(Config) ->
    Store = store(Config),
    Listener = listener(Config),
    Port = sql_stream_store_hal:port(Listener),
    ok = sql_stream_store:dispose(Store),
    {error, disposed} = sql_stream_store:read_head_position(Store),
    true = is_process_alive(Listener),
    Port = sql_stream_store_hal:port(Listener),
    {ok, 308, Headers, <<>>} = sql_stream_store_hal_client:get(Port, spike_path()),
    assert_relative_location(Headers, Port).

second_dispose_is_ok(Config) ->
    Store = store(Config),
    ok = sql_stream_store_hal:stop(listener(Config)),
    ok = sql_stream_store:dispose(Store),
    ok = sql_stream_store:dispose(Store).

redirect_308_location_stays_relative(Config) ->
    Port = sql_stream_store_hal:port(listener(Config)),
    Expected = sql_stream_store_hal_handler:spike_location(),
    {ok, 308, Headers, Body} = sql_stream_store_hal_client:get(Port, spike_path()),
    Expected = sql_stream_store_hal_client:header(<<"location">>, Headers),
    <<>> = Body,
    assert_content_length(Headers, Body),
    assert_relative_location(Headers, Port),
    %% Following would request the resolved target and not get 308.
    nomatch = binary:match(Expected, <<"://">>),
    nomatch = binary:match(Expected, <<"http">>).

client_reads_content_length_body(Config) ->
    Port = sql_stream_store_hal:port(listener(Config)),
    %% GET / is the index. The body is still a Content-Length proof.
    Body = sql_stream_store_hal_index:response_body(
        sql_stream_store_hal_index:build(store(Config), #{})
    ),
    {ok, 200, Headers, Body} = sql_stream_store_hal_client:get(Port, <<"/">>),
    assert_content_length(Headers, Body),
    false = has_header(<<"transfer-encoding">>, Headers),
    <<"application/hal+json">> = sql_stream_store_hal_client:header(<<"content-type">>, Headers),
    false = has_header(<<"etag">>, Headers),
    false = has_header(<<"cache-control">>, Headers),
    nomatch = binary:match(Body, integer_to_binary(Port)),
    nomatch = binary:match(Body, <<"\"templated\":false">>),
    nomatch = binary:match(Body, <<"\"title\":null">>),
    assert_index(json:decode(Body)),
    {ok, #append_result{}} = append(store(Config), <<"after-index">>),
    {ok, 200, _, Body} = sql_stream_store_hal_client:get(Port, <<"/">>).

application_supervisor_does_not_bind_a_port(Config) ->
    Listener = listener(Config),
    Before = supervisor:which_children(sql_stream_store_hal_listener_sup),
    {ok, _} = application:ensure_all_started(sql_stream_store_hal),
    %% Application start adds the listener pool, not a listener.
    Root = supervisor:which_children(sql_stream_store_hal_sup),
    true = lists:all(fun({_, Pid, supervisor, _}) -> is_pid(Pid) end, Root),
    {workers, 0} = lists:keyfind(workers, 1, supervisor:count_children(sql_stream_store_hal_sup)),
    Before = supervisor:which_children(sql_stream_store_hal_listener_sup),
    true = is_process_alive(Listener),
    true = lists:keymember(Listener, 2, Before),
    true = sql_stream_store_hal:port(Listener) > 0.

unknown_module_provider_does_not_throw(Config) ->
    {ok, Listener} = sql_stream_store_hal:start_link(
        {store, sql_stream_store_custom_store, undefined},
        #{port => 0}
    ),
    try
        Port = sql_stream_store_hal:port(Listener),
        true = is_integer(Port),
        true = Port > 0,
        true = Port =/= sql_stream_store_hal:port(listener(Config)),
        #{provider := <<"sql_stream_store_custom_store">>} =
            sql_stream_store_hal_index:build(
                {store, sql_stream_store_custom_store, undefined},
                #{}
            )
    after
        ok = sql_stream_store_hal:stop(Listener)
    end.

index_provider_map(_Config) ->
    InMemory = {store, sql_stream_store_in_memory_store, self()},
    #{
        provider := <<"InMemory">>,
        versions := #{
            <<"streamStore">> := <<"unknown">>,
            <<"Server">> := <<"unknown">>
        }
    } = sql_stream_store_hal_index:build(InMemory, #{}),
    <<"Postgres">> = provider(sql_stream_store_postgres_store),
    <<"MySql">> = provider(sql_stream_store_mysql_store),
    <<"MsSql">> = provider(sql_stream_store_mssql_store),
    <<"Sqlite">> = provider(sql_stream_store_sqlite_store),
    %% Not `Substring(0, Length - 11)`.
    <<"sql_stream_store_custom_store">> = provider(sql_stream_store_custom_store),
    #{
        provider := <<"Custom">>,
        versions := #{
            <<"streamStore">> := <<"1.2.3">>,
            <<"Hal">> := <<"9">>
        }
    } = sql_stream_store_hal_index:build(InMemory, #{
        provider => <<"Custom">>,
        server_name => <<"Hal">>,
        server_version => <<"9">>,
        stream_store_version => <<"1.2.3">>
    }),
    Index = sql_stream_store_hal_index:build(InMemory, #{}),
    Index = sql_stream_store_hal_index:build(InMemory, #{}).

provider(Module) ->
    maps:get(provider, sql_stream_store_hal_index:build({store, Module, undefined}, #{})).

start_store() ->
    GetUtcNow = fun() -> erlang:system_time(microsecond) end,
    {ok, Pid} = sql_stream_store_in_memory_store:start(#{get_utc_now => GetUtcNow}),
    sql_stream_store:store(sql_stream_store_in_memory_store, Pid).

append(Store, StreamId) ->
    sql_stream_store:append_to_stream(
        Store,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [#new_stream_message{
            message_id = <<"11111111-1111-1111-1111-111111111111">>,
            type = <<"type">>,
            json_data = <<"{}">>,
            json_metadata = <<"{}">>
        }]
    ).

store(Config) ->
    proplists:get_value(store, Config).

listener(Config) ->
    proplists:get_value(listener, Config).

store_pid({store, _, Pid}) ->
    Pid.

stop_listener(undefined) ->
    ok;
stop_listener(Pid) when is_pid(Pid) ->
    case is_process_alive(Pid) of
        true ->
            ok = sql_stream_store_hal:stop(Pid);
        false ->
            ok
    end.

dispose_store(undefined) ->
    ok;
dispose_store(Store) ->
    ok = sql_stream_store:dispose(Store).

%% A connect error means nothing accepted. A socket that accepts and
%% then dies is the same close race. An HTTP response would mean the
%% listener is still serving.
assert_not_serving(Port) ->
    case gen_tcp:connect({127, 0, 0, 1}, Port, [binary, {active, false}], 1000) of
        {error, econnrefused} ->
            ok;
        {error, econnreset} ->
            ok;
        {ok, Sock} ->
            not_serving_socket(Sock)
    end.

not_serving_socket(Sock) ->
    _ = gen_tcp:send(
        Sock,
        <<"GET /spike HTTP/1.1\r\nHost: 127.0.0.1\r\nConnection: close\r\n\r\n">>
    ),
    Result = gen_tcp:recv(Sock, 0, 200),
    _ = gen_tcp:close(Sock),
    case Result of
        {error, _} ->
            ok;
        {ok, Bin} ->
            error({still_serving, Bin})
    end.

spike_path() ->
    sql_stream_store_hal_handler:spike_path().

assert_relative_location(Headers, Port) ->
    Location = sql_stream_store_hal_client:header(<<"location">>, Headers),
    Location = sql_stream_store_hal_handler:spike_location(),
    nomatch = binary:match(Location, <<"://">>),
    nomatch = binary:match(Location, <<"127.0.0.1">>),
    nomatch = binary:match(Location, integer_to_binary(Port)),
    case Location of
        <<$/, _/binary>> ->
            error({absolute_path, Location});
        _ ->
            ok
    end.

assert_index(#{
    <<"provider">> := <<"InMemory">>,
    <<"versions">> := #{
        <<"streamStore">> := <<"unknown">>,
        <<"Server">> := <<"unknown">>
    },
    <<"_links">> := Links
} = Doc) ->
    false = maps:is_key(<<"_embedded">>, Doc),
    assert_hal_link(Links, <<"streamStore:index">>, <<"./">>, <<"Index">>, false),
    assert_hal_link(Links, <<"self">>, <<"./">>, <<"Index">>, false),
    assert_hal_link(Links, <<"streamStore:find">>, <<"./streams/{streamId}">>, <<"Find a Stream">>, true),
    assert_hal_link(
        Links,
        <<"streamStore:feed-browser">>,
        <<"./streams{?p,t,m}">>,
        <<"Browse Streams">>,
        true
    ),
    assert_hal_link(Links, <<"streamStore:feed">>, <<"./stream">>, undefined, false),
    Curies = maps:get(<<"curies">>, Links),
    <<"./docs/{rel}">> = maps:get(<<"href">>, Curies),
    true = maps:get(<<"templated">>, Curies),
    <<"Documentation">> = maps:get(<<"title">>, Curies),
    <<"streamStore">> = maps:get(<<"name">>, Curies),
    <<"en">> = maps:get(<<"hreflang">>, Curies),
    <<"text/markdown">> = maps:get(<<"type">>, Curies).

assert_hal_link(Links, Rel, Href, Title, Templated) ->
    Link = maps:get(Rel, Links),
    Href = maps:get(<<"href">>, Link),
    <<"application/hal+json">> = maps:get(<<"type">>, Link),
    case Title of
        undefined ->
            false = maps:is_key(<<"title">>, Link);
        _ ->
            Title = maps:get(<<"title">>, Link)
    end,
    case Templated of
        true ->
            true = maps:get(<<"templated">>, Link);
        false ->
            false = maps:is_key(<<"templated">>, Link)
    end.

assert_content_length(Headers, Body) ->
    Length = sql_stream_store_hal_client:header(<<"content-length">>, Headers),
    Length = integer_to_binary(byte_size(Body)),
    false = has_header(<<"transfer-encoding">>, Headers).

has_header(Name, Headers) ->
    Name1 = string:lowercase(Name),
    lists:any(fun({Key, _}) -> string:lowercase(Key) =:= Name1 end, Headers).
