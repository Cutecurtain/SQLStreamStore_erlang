%%%-------------------------------------------------------------------
%% @doc One new in-memory store and one listener on port 0 per testcase.
%%
%% Does not use `sql_stream_store_ct_hook` and does not set
%% `store_factory`. The client module's default `Accept` is
%% `application/hal+json`. A test header replaces that default.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_fixture).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([
    init/1,
    finish/1,
    port/1,
    store/1,
    request/3,
    request/4,
    follow/3,
    follow/4,
    header/2,
    has_header/2,
    write_n/3,
    new_guid/0
]).

init(Config) ->
    Store = start_store(),
    {ok, Listener} = sql_stream_store_hal:start_link(Store, #{}),
    Port = sql_stream_store_hal:port(Listener),
    [{store, Store}, {listener, Listener}, {port, Port} | Config].

%% Stop the listener first. Then dispose the store. A second dispose
%% is ok. Do not kill the listener to dispose the store.
finish(Config) ->
    stop_listener(proplists:get_value(listener, Config)),
    dispose_store(proplists:get_value(store, Config)),
    Config.

port(Config) ->
    proplists:get_value(port, Config).

store(Config) ->
    proplists:get_value(store, Config).

request(Config, Method, Path) ->
    request(Config, Method, Path, []).

request(Config, Method, Path, Headers) ->
    sql_stream_store_hal_client:request(port(Config), Method, Path, Headers, <<>>).

%% Follows 301, 302, 303, and 308. Does not follow 307. The last
%% element is the final request target.
follow(Config, Method, Path) ->
    follow(Config, Method, Path, []).

follow(Config, Method, Path, Headers) ->
    sql_stream_store_hal_client:follow(port(Config), Method, Path, Headers, <<>>).

header(Name, Headers) ->
    sql_stream_store_hal_client:header(Name, Headers).

has_header(Name, Headers) ->
    Name1 = string:lowercase(Name),
    lists:any(fun({Key, _}) -> string:lowercase(Key) =:= Name1 end, Headers).

%% Append through the store, not through HTTP. Expected version any.
%% Type `<<"type">>`. JSON data `<<"{}">>`. JSON metadata `<<"{}">>`.
%% Message ids are random lowercase dashed guids.
write_n(Config, StreamId, N) when is_integer(N), N >= 0 ->
    Messages = [
        #new_stream_message{
            message_id = new_guid(),
            type = <<"type">>,
            json_data = <<"{}">>,
            json_metadata = <<"{}">>
        }
     || _ <- lists:seq(1, N)
    ],
    sql_stream_store:append_to_stream(store(Config), StreamId, ?EXPECTED_VERSION_ANY, Messages).

new_guid() ->
    <<A:32, B:16, C:16, D:16, E:48>> = crypto:strong_rand_bytes(16),
    iolist_to_binary(io_lib:format(
        "~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b",
        [A, B, C, D, E]
    )).

start_store() ->
    GetUtcNow = fun() -> erlang:system_time(microsecond) end,
    {ok, Pid} = sql_stream_store_in_memory_store:start(#{get_utc_now => GetUtcNow}),
    sql_stream_store:store(sql_stream_store_in_memory_store, Pid).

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
