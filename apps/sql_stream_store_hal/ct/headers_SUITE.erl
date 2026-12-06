%%%-------------------------------------------------------------------
%% @doc Port of `HeadersTests`.
%%
%% Writes 10 messages through the store, then GET and HEAD the
%% canonical backwards all-stream URL. `SSS-HeadPosition` is the page
%% max, compared to the store head. Does not follow redirects. The
%% request is already canonical.
%% @end
%%%-------------------------------------------------------------------

-module(headers_SUITE).

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([all_stream_head_link/1]).

-define(STREAM_ID, <<"a-stream">>).
-define(PATH, <<"stream?d=b&p=-1&m=20&e=1">>).

suite() ->
    [{timetrap, {seconds, 60}}].

all() ->
    [all_stream_head_link].

init_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:init(Config).

end_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:finish(Config).

all_stream_head_link(_Config) ->
    lists:foreach(
        fun(Method) ->
            row(Method, fun() -> all_stream_head_link_row(Method) end)
        end,
        [<<"HEAD">>, <<"GET">>]
    ).

all_stream_head_link_row(Method) ->
    with_fixture(fun(Config) ->
        {ok, _} = sql_stream_store_hal_fixture:write_n(Config, ?STREAM_ID, 10),
        {ok, Position} = sql_stream_store:read_head_position(sql_stream_store_hal_fixture:store(Config)),
        {ok, Status, Headers, Body} = sql_stream_store_hal_fixture:request(Config, Method, ?PATH),
        true = Status >= 200 andalso Status < 300,
        Expected = integer_to_binary(Position),
        Expected = sql_stream_store_hal_fixture:header(<<"sss-headposition">>, Headers),
        case Method of
            <<"HEAD">> ->
                <<>> = Body;
            <<"GET">> ->
                ok
        end
    end).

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
