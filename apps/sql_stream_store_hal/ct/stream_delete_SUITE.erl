%%%-------------------------------------------------------------------
%% @doc Port of `StreamDeleteTests`.
%%
%% Each theory row gets a new in-memory store and a new listener.
%% `WriteNMessages` appends through the store, expected version any,
%% not through HTTP.
%% @end
%%%-------------------------------------------------------------------

-module(stream_delete_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([expected_version/1, wrong_expected_version/1]).

-define(STREAM, <<"a-stream">>).

suite() ->
    [{timetrap, {seconds, 60}}].

all() ->
    [expected_version, wrong_expected_version].

init_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:init(Config).

end_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:finish(Config).

%% Any, the current version, and a missing header. 204, Content-Length
%% present and zero. The stream is gone.
expected_version(_Config) ->
    lists:foreach(
        fun(Version) ->
            row(Version, fun() -> expected_version_row(Version) end)
        end,
        [any, 0, missing]
    ).

expected_version_row(Version) ->
    with_fixture(fun(Config) ->
        ok = write_n_messages(store(Config), ?STREAM, 1),
        {ok, 204, Headers, <<>>} = delete(Config, version_header(Version)),
        true = sql_stream_store_hal_fixture:has_header(<<"content-length">>, Headers),
        <<"0">> = sql_stream_store_hal_fixture:header(<<"content-length">>, Headers),
        {ok, Page} = read(Config),
        stream_not_found = Page#read_stream_page.status
    end).

%% No-stream and a version that is not current. 409. The stream stays.
wrong_expected_version(_Config) ->
    lists:foreach(
        fun(Version) ->
            row(Version, fun() -> wrong_expected_version_row(Version) end)
        end,
        [?EXPECTED_VERSION_NO_STREAM, 2]
    ).

wrong_expected_version_row(Version) ->
    with_fixture(fun(Config) ->
        ok = write_n_messages(store(Config), ?STREAM, 1),
        {ok, 409, Headers, Body} = delete(Config, version_header(Version)),
        <<"application/hal+json">> = sql_stream_store_hal_fixture:header(<<"content-type">>, Headers),
        nomatch = binary:match(sql_stream_store_hal_fixture:header(<<"content-type">>, Headers), <<"charset">>),
        #{
            <<"type">> := <<"WrongExpectedVersionException">>,
            <<"title">> := <<"Wrong expected version.">>,
            <<"detail">> := Detail
        } = json:decode(Body),
        ExpectedDetail = iolist_to_binary([
            <<"Append failed due to WrongExpectedVersion.Stream: ">>,
            ?STREAM,
            <<", Expected version: ">>,
            integer_to_binary(Version)
        ]),
        ExpectedDetail = Detail,
        {ok, Page} = read(Config),
        success = Page#read_stream_page.status
    end).

version_header(missing) ->
    [];
version_header(any) ->
    version_header(?EXPECTED_VERSION_ANY);
version_header(Version) when is_integer(Version) ->
    [{<<"SSS-ExpectedVersion">>, integer_to_binary(Version)}].

delete(Config, Headers) ->
    sql_stream_store_hal_client:request(
        sql_stream_store_hal_fixture:port(Config),
        <<"DELETE">>,
        <<"/streams/", ?STREAM/binary>>,
        Headers,
        <<>>
    ).

read(Config) ->
    sql_stream_store:read_stream_forwards(store(Config), ?STREAM, 0, 1, false).

%% Expected version any. Type `<<"type">>`. JSON data `<<"{}">>`.
%% JSON metadata `<<"{}">>`. Message ids are random lowercase dashed
%% guids. Through the store, not HTTP.
write_n_messages(_Store, _StreamId, 0) ->
    ok;
write_n_messages(Store, StreamId, N) when N > 0 ->
    Messages = [new_message() || _ <- lists:seq(1, N)],
    {ok, _} = sql_stream_store:append_to_stream(Store, StreamId, ?EXPECTED_VERSION_ANY, Messages),
    ok.

new_message() ->
    #new_stream_message{
        message_id = new_guid(),
        type = <<"type">>,
        json_data = <<"{}">>,
        json_metadata = <<"{}">>
    }.

new_guid() ->
    <<A:32, B:16, C:16, D:16, E:48>> = crypto:strong_rand_bytes(16),
    iolist_to_binary(io_lib:format(
        "~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b",
        [A, B, C, D, E]
    )).

store(Config) ->
    proplists:get_value(store, Config).

with_fixture(Fun) ->
    Config = sql_stream_store_hal_fixture:init([]),
    try
        Fun(Config)
    after
        sql_stream_store_hal_fixture:finish(Config)
    end.

row(Label, Fun) ->
    try
        Fun()
    catch
        Class:Reason:Stack ->
            ct:pal("row ~p failed ~p:~p", [Label, Class, Reason]),
            erlang:raise(Class, Reason, Stack)
    end.
