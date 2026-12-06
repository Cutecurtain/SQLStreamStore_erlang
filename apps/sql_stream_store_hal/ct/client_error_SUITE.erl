%%%-------------------------------------------------------------------
%% @doc Port of `ClientErrorTests`.
%%
%% Theory rows keep the C# request and assertions. HttpMethod is the
%% public static properties on netcoreapp2.1: Get, Put, Post, Delete,
%% Head, Options, Trace, Patch. Connect is internal and is not in
%% that set.
%% @end
%%%-------------------------------------------------------------------

-module(client_error_SUITE).

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    method_not_allowed/1,
    not_acceptable/1,
    head_discards_the_index_body/1,
    accept_matching/1,
    unmatched_and_fallthrough/1
]).

suite() ->
    [{timetrap, {seconds, 60}}].

all() ->
    [
        method_not_allowed,
        not_acceptable,
        head_discards_the_index_body,
        accept_matching,
        unmatched_and_fallthrough
    ].

init_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:init(Config).

end_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:finish(Config).

%% Public static `HttpMethod` properties. Declaration order in
%% netcoreapp2.1. Not Connect.
all_methods() ->
    [
        <<"GET">>,
        <<"PUT">>,
        <<"POST">>,
        <<"DELETE">>,
        <<"HEAD">>,
        <<"OPTIONS">>,
        <<"TRACE">>,
        <<"PATCH">>
    ].

%% `{uri, not acceptable media types, methods that are not 405}`.
%% OPTIONS is always allowed and is added when the row is run.
resources() ->
    [
        {<<"/">>, [<<"text/markdown">>, <<"text/plain">>], [<<"GET">>, <<"HEAD">>]},
        {<<"/stream">>, [<<"text/markdown">>, <<"text/plain">>], [<<"GET">>, <<"HEAD">>]},
        {<<"/streams/a-stream">>, [<<"text/markdown">>, <<"text/plain">>], [
            <<"GET">>,
            <<"HEAD">>,
            <<"POST">>,
            <<"DELETE">>
        ]},
        {<<"/streams/a-stream/0">>, [<<"text/markdown">>, <<"text/plain">>], [
            <<"GET">>,
            <<"HEAD">>,
            <<"DELETE">>
        ]},
        {<<"/streams/a-stream/metadata">>, [<<"text/markdown">>, <<"text/plain">>], [
            <<"GET">>,
            <<"HEAD">>,
            <<"POST">>
        ]},
        {<<"/docs/doc">>, [<<"application/hal+json">>, <<"text/plain">>], [<<"GET">>, <<"HEAD">>]}
    ].

%% Plan order. The C# assertion ignores order. The wire value does not.
plan_allowed(<<"/">>) ->
    <<"GET,OPTIONS,HEAD">>;
plan_allowed(<<"/stream">>) ->
    <<"GET,OPTIONS,HEAD">>;
plan_allowed(<<"/streams/a-stream">>) ->
    <<"POST,GET,DELETE,OPTIONS,HEAD">>;
plan_allowed(<<"/streams/a-stream/0">>) ->
    <<"GET,DELETE,OPTIONS,HEAD">>;
plan_allowed(<<"/streams/a-stream/metadata">>) ->
    <<"GET,POST,OPTIONS,HEAD">>;
plan_allowed(<<"/docs/doc">>) ->
    <<"GET,OPTIONS,HEAD">>.

method_not_allowed(Config) ->
    lists:foreach(
        fun({Uri, _NotAcceptable, Methods}) ->
            Allowed = Methods ++ [<<"OPTIONS">>],
            Disallowed = all_methods() -- Allowed,
            Expected = plan_allowed(Uri),
            lists:foreach(
                fun(Method) ->
                    row(Method, Uri, fun() ->
                        {ok, 405, Headers, <<>>} = request(Config, Method, Uri, []),
                        Expected = header(<<"allowed">>, Headers),
                        Expected = header(<<"allow">>, Headers),
                        nomatch = binary:match(Expected, <<" ">>),
                        true = lists:sort(split(Expected)) =:= lists:sort(Allowed)
                    end)
                end,
                Disallowed
            )
        end,
        resources()
    ).

not_acceptable(Config) ->
    lists:foreach(
        fun({Uri, NotAcceptable, Methods}) ->
            %% Deletes do not check Accept. The C# row drops them.
            Checked = Methods -- [<<"DELETE">>],
            lists:foreach(
                fun(Method) ->
                    lists:foreach(
                        fun(MediaType) ->
                            row(Method, Uri, fun() ->
                                {ok, 406, Headers, Body} = request(Config, Method, Uri, [
                                    {<<"accept">>, MediaType}
                                ]),
                                assert_not_acceptable(Method, Uri, Headers, Body)
                            end)
                        end,
                        NotAcceptable
                    )
                end,
                Checked
            )
        end,
        resources()
    ).

head_discards_the_index_body(Config) ->
    {ok, 200, Headers, <<>>} = request(Config, <<"HEAD">>, <<"/">>, []),
    <<"application/hal+json">> = header(<<"content-type">>, Headers),
    <<"0">> = header(<<"content-length">>, Headers),
    false = has_header(<<"etag">>, Headers),
    false = has_header(<<"cache-control">>, Headers),
    false = has_header(<<"transfer-encoding">>, Headers).

accept_matching(Config) ->
    %% `Application/HAL+JSON` matches. `*/*` matches. `application/*`
    %% does not. `q=0` is not a rejection.
    {ok, 200, _, Body} = request(Config, <<"GET">>, <<"/">>, [
        {<<"accept">>, <<"Application/HAL+JSON">>}
    ]),
    true = byte_size(Body) > 0,
    {ok, 200, _, Body} = request(Config, <<"GET">>, <<"/">>, [{<<"accept">>, <<"*/*">>}]),
    {ok, 200, _, Body} = request(Config, <<"GET">>, <<"/">>, [
        {<<"accept">>, <<"application/hal+json;q=0">>}
    ]),
    {ok, 406, _, _} = request(Config, <<"GET">>, <<"/">>, [{<<"accept">>, <<"application/*">>}]),
    %% Lowercase `get` matches the GET branch. Lowercase `head` does not
    %% get rewritten, is allowed, and falls through.
    {ok, 200, _, Body} = request(Config, <<"get">>, <<"/">>, []),
    {ok, 404, _, <<>>} = request(Config, <<"head">>, <<"/">>, []).

unmatched_and_fallthrough(Config) ->
    {ok, 404, Headers, <<>>} = request(Config, <<"GET">>, <<"/no-such">>, []),
    false = has_header(<<"content-type">>, Headers),
    <<"0">> = header(<<"content-length">>, Headers),
    %% `/docs` does not match docs. Junk and overflow do not match
    %% `/stream/{position}`.
    {ok, 404, _, <<>>} = request(Config, <<"GET">>, <<"/docs">>, []),
    {ok, 404, _, <<>>} = request(Config, <<"GET">>, <<"/stream/not-a-position">>, []),
    {ok, 404, _, <<>>} = request(Config, <<"GET">>, <<"/stream/9223372036854775808">>, []),
    {ok, 404, _, <<>>} = request(Config, <<"OPTIONS">>, <<"/stream/not-a-position">>, []),
    %% `-1` matches the all-stream-message allow-list.
    {ok, 200, Minus, <<>>} = request(Config, <<"OPTIONS">>, <<"/stream/-1">>, []),
    <<"GET,OPTIONS,HEAD">> = header(<<"access-control-allow-methods">>, Minus),
    false = has_header(<<"allowed">>, Minus),
    %% A guid segment is the message allow-list. GET does not check
    %% Accept and falls through. An int segment checks Accept.
    Guid = <<"/streams/a-stream/00000000-0000-0000-0000-000000000000">>,
    {ok, 404, _, <<>>} = request(Config, <<"GET">>, Guid, [{<<"accept">>, <<"text/plain">>}]),
    {ok, 406, _, _} = request(Config, <<"GET">>, <<"/streams/a-stream/0">>, [
        {<<"accept">>, <<"text/plain">>}
    ]),
    %% Unmatched paths stay 404 empty. No HAL document. `/stream/0` is
    %% the all-stream message and is not this case. A guid GET and
    %% HEAD stay empty even when Accept is `application/hal+json`.
    %% Do not scan the stream to invent a read-by-id.
    {ok, 404, _, <<>>} = request(Config, <<"GET">>, <<"/not-a-route">>, []),
    {ok, 404, GuidHeaders, <<>>} = request(Config, <<"GET">>, Guid, []),
    false = has_header(<<"content-type">>, GuidHeaders),
    {ok, 404, _, <<>>} = request(Config, <<"HEAD">>, Guid, []).

assert_not_acceptable(<<"HEAD">>, _Uri, Headers, Body) ->
    <<>> = Body,
    <<"0">> = header(<<"content-length">>, Headers),
    <<"application/hal+json">> = header(<<"content-type">>, Headers);
assert_not_acceptable(_Method, Uri, Headers, Body) ->
    <<"application/hal+json">> = header(<<"content-type">>, Headers),
    nomatch = binary:match(header(<<"content-type">>, Headers), <<"charset">>),
    Expected = not_acceptable_body(Uri),
    Expected = Body,
    Length = integer_to_binary(byte_size(Body)),
    Length = header(<<"content-length">>, Headers).

not_acceptable_body(<<"/docs/", _/binary>>) ->
    <<
        "{\"type\":\"Not Acceptable\",\"title\":\"Not Acceptable\","
        "\"detail\":\"The target resource only understands text/markdown, application/schema+json.\"}"
    >>;
not_acceptable_body(_) ->
    <<
        "{\"type\":\"Not Acceptable\",\"title\":\"Not Acceptable\","
        "\"detail\":\"The target resource only understands application/hal+json.\"}"
    >>.

request(Config, Method, Path, Headers) ->
    sql_stream_store_hal_fixture:request(Config, Method, Path, Headers).

header(Name, Headers) ->
    sql_stream_store_hal_fixture:header(Name, Headers).

has_header(Name, Headers) ->
    sql_stream_store_hal_fixture:has_header(Name, Headers).

split(Value) ->
    binary:split(Value, <<",">>, [global]).

row(Method, Uri, Fun) ->
    try
        Fun()
    catch
        Class:Reason:Stack ->
            ct:pal("row ~s ~s failed ~p:~p", [Method, Uri, Class, Reason]),
            erlang:raise(Class, Reason, Stack)
    end.
