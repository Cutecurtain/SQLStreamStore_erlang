%%%-------------------------------------------------------------------
%% @doc Port of `OptionsTests`.
%%
%% The theory rows keep the C# request and the split, order-independent
%% assertion. The wire value is the plan's comma-separated list, no
%% spaces. `OPTIONS /streams` is the CORS response. That fill-in is
%% not a C# row.
%% @end
%%%-------------------------------------------------------------------

-module(options_SUITE).

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    options_returns_the_correct_cors_headers/1,
    browser_options_is_cors/1
]).

suite() ->
    [{timetrap, {seconds, 60}}].

all() ->
    [
        options_returns_the_correct_cors_headers,
        browser_options_is_cors
    ].

init_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:init(Config).

end_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:finish(Config).

cases() ->
    [
        {<<"/stream">>, [<<"GET">>, <<"HEAD">>, <<"OPTIONS">>], <<"GET,OPTIONS,HEAD">>},
        {<<"/stream/123">>, [<<"GET">>, <<"HEAD">>, <<"OPTIONS">>], <<"GET,OPTIONS,HEAD">>},
        {
            <<"/streams/a-stream">>,
            [<<"GET">>, <<"HEAD">>, <<"OPTIONS">>, <<"DELETE">>, <<"POST">>],
            <<"POST,GET,DELETE,OPTIONS,HEAD">>
        },
        {
            <<"/streams/a-stream/0">>,
            [<<"GET">>, <<"HEAD">>, <<"DELETE">>, <<"OPTIONS">>],
            <<"GET,DELETE,OPTIONS,HEAD">>
        },
        {
            <<"/streams/a-stream/00000000-0000-0000-0000-000000000000">>,
            [<<"GET">>, <<"HEAD">>, <<"DELETE">>, <<"OPTIONS">>],
            <<"GET,DELETE,OPTIONS,HEAD">>
        },
        {
            <<"/streams/a-stream/metadata">>,
            [<<"GET">>, <<"HEAD">>, <<"POST">>, <<"OPTIONS">>],
            <<"GET,POST,OPTIONS,HEAD">>
        },
        {<<"/docs/doc">>, [<<"GET">>, <<"HEAD">>, <<"OPTIONS">>], <<"GET,OPTIONS,HEAD">>}
    ].

options_returns_the_correct_cors_headers(Config) ->
    lists:foreach(
        fun({Uri, Methods, Plan}) ->
            row(Uri, fun() ->
                {ok, 200, Headers, <<>>} =
                    sql_stream_store_hal_fixture:request(Config, <<"OPTIONS">>, Uri),
                assert_split(
                    <<"access-control-allow-headers">>,
                    Headers,
                    [<<"Content-Type">>, <<"X-Requested-With">>, <<"Authorization">>]
                ),
                assert_split(<<"access-control-allow-origin">>, Headers, [<<"*">>]),
                assert_split(<<"access-control-allow-methods">>, Headers, Methods),
                Plan = header(<<"access-control-allow-methods">>, Headers),
                nomatch = binary:match(Plan, <<" ">>),
                <<"Content-Type,X-Requested-With,Authorization">> =
                    header(<<"access-control-allow-headers">>, Headers),
                <<"*">> = header(<<"access-control-allow-origin">>, Headers),
                false = has_header(<<"allowed">>, Headers),
                false = has_header(<<"allow">>, Headers),
                <<"0">> = header(<<"content-length">>, Headers)
            end)
        end,
        cases()
    ).

browser_options_is_cors(Config) ->
    {ok, 200, Headers, <<>>} =
        sql_stream_store_hal_fixture:request(Config, <<"OPTIONS">>, <<"/streams">>),
    <<"GET,OPTIONS,HEAD">> = header(<<"access-control-allow-methods">>, Headers),
    <<"Content-Type,X-Requested-With,Authorization">> =
        header(<<"access-control-allow-headers">>, Headers),
    <<"*">> = header(<<"access-control-allow-origin">>, Headers),
    false = has_header(<<"allowed">>, Headers),
    {ok, 405, Denied, <<>>} =
        sql_stream_store_hal_fixture:request(Config, <<"POST">>, <<"/streams">>),
    <<"GET,OPTIONS,HEAD">> = header(<<"allowed">>, Denied),
    <<"GET,OPTIONS,HEAD">> = header(<<"allow">>, Denied),
    false = has_header(<<"access-control-allow-origin">>, Denied).

header(Name, Headers) ->
    sql_stream_store_hal_fixture:header(Name, Headers).

has_header(Name, Headers) ->
    sql_stream_store_hal_fixture:has_header(Name, Headers).

assert_split(Name, Headers, Expected) ->
    Values = lists:flatmap(
        fun(Value) -> binary:split(Value, <<",">>, [global]) end,
        [header(Name, Headers)]
    ),
    true = lists:sort(Values) =:= lists:sort(Expected).

row(Uri, Fun) ->
    try
        Fun()
    catch
        Class:Reason:Stack ->
            ct:pal("row OPTIONS ~s failed ~p:~p", [Uri, Class, Reason]),
            erlang:raise(Class, Reason, Stack)
    end.
