%%%-------------------------------------------------------------------
%% @doc Stream browser. Not a C# class.
%%
%% One new in-memory store and one listener on port 0 per testcase.
%% Does not use the root hook and does not set `store_factory`.
%% Does not follow redirects. Links stay relative. The port must not
%% appear in a link, a `Location`, or a body.
%% @end
%%%-------------------------------------------------------------------

-module(hal_browser_SUITE).

-compile({no_auto_import, [link/2]}).

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    empty_store/1,
    list_patterns/1,
    methods/1,
    next_uses_page_token/1,
    max_count/1,
    list_link_encoding/1
]).

suite() ->
    [{timetrap, {seconds, 120}}].

all() ->
    [
        empty_store,
        list_patterns,
        next_uses_page_token,
        max_count,
        list_link_encoding,
        methods
    ].

init_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:init(Config).

end_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:finish(Config).

%% Empty store. Self is the concrete list URL. Browse is that same
%% URL, not the index template. Prefix for `/streams` is `""`.
%% The in-memory empty page token is `<<"0">>`, so continuationToken
%% is present and there is one next. No ETag. No Cache-Control.
%% No 308. No Accept check.
empty_store(Config) ->
    {ok, 200, Headers, Body} = request(Config, <<"GET">>, <<"/streams">>),
    assert_ok_list(Config, Headers, Body),
    Doc = json:decode(Body),
    <<"0">> = maps:get(<<"continuationToken">>, Doc),
    <<"streams?p=&t=&m=100&c=">> = href(Doc, <<"self">>),
    <<"streams?p=&t=&m=100&c=">> = href(Doc, <<"streamStore:feed-browser">>),
    <<"streams?p=&t=&m=100&c=0">> = href(Doc, <<"next">>),
    true = is_map(link(Doc, <<"next">>)),
    false = templated(link(Doc, <<"streamStore:feed-browser">>)),
    nomatch = binary:match(Body, <<"streams{?p">>),
    <<>> = href(Doc, <<"streamStore:index">>),
    <<"streams/{streamId}">> = href(Doc, <<"streamStore:find">>),
    <<"Find a Stream">> = maps:get(<<"title">>, link(Doc, <<"streamStore:find">>)),
    true = templated(link(Doc, <<"streamStore:find">>)),
    assert_curies(link(Doc, <<"curies">>), <<>>),
    [] = feeds(Doc),
    {ok, 200, HtmlHeaders, HtmlBody} = request(Config, <<"GET">>, <<"/streams">>, [
        {<<"accept">>, <<"text/html">>}
    ]),
    assert_ok_list(Config, HtmlHeaders, HtmlBody),
    <<"streams?p=&t=&m=100&c=">> = href(json:decode(HtmlBody), <<"self">>).

%% Two streams through the store, not through HTTP. `t=s` is
%% starts-with. `t=e` is ends-with. `t=S` and `t=E` count. Links
%% still write lowercase. Any other `t`, including missing, is
%% anything, and `p` is ignored. `p` missing with `t=s` is
%% starts-with of empty, not anything.
list_patterns(Config) ->
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, <<"alpha">>, 1),
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, <<"a/b">>, 1),
    {ok, 200, Headers, Body} = request(Config, <<"GET">>, <<"/streams?p=a&t=s&m=10">>),
    assert_ok_list(Config, Headers, Body),
    Doc = json:decode(Body),
    [
        {<<"streams/alpha">>, <<"alpha">>},
        {<<"streams/a%252fb">>, <<"a/b">>}
    ] = feed_pairs(Doc),
    <<"streams?p=a&t=s&m=10&c=">> = href(Doc, <<"self">>),
    <<"s">> = query_value(href(Doc, <<"self">>), <<"t">>),
    lists:foreach(fun assert_feed_shape/1, feeds(Doc)),
    {ok, 200, _, Ends} = request(Config, <<"GET">>, <<"/streams?p=a&t=e&m=10">>),
    EndsDoc = json:decode(Ends),
    [{<<"streams/alpha">>, <<"alpha">>}] = feed_pairs(EndsDoc),
    <<"e">> = query_value(href(EndsDoc, <<"self">>), <<"t">>),
    {ok, 200, _, UpperS} = request(Config, <<"GET">>, <<"/streams?p=a&t=S&m=10">>),
    UpperSDoc = json:decode(UpperS),
    Pairs = feed_pairs(Doc),
    Pairs = feed_pairs(UpperSDoc),
    <<"streams?p=a&t=s&m=10&c=">> = href(UpperSDoc, <<"self">>),
    nomatch = binary:match(href(UpperSDoc, <<"self">>), <<"t=S">>),
    {ok, 200, _, UpperE} = request(Config, <<"GET">>, <<"/streams?p=a&t=E&m=10">>),
    UpperEDoc = json:decode(UpperE),
    EndPairs = feed_pairs(EndsDoc),
    EndPairs = feed_pairs(UpperEDoc),
    <<"streams?p=a&t=e&m=10&c=">> = href(UpperEDoc, <<"self">>),
    nomatch = binary:match(href(UpperEDoc, <<"self">>), <<"t=E">>),
    {ok, 200, _, Other} = request(Config, <<"GET">>, <<"/streams?p=nope&t=x&m=10">>),
    OtherDoc = json:decode(Other),
    Pairs = feed_pairs(Doc),
    Pairs = feed_pairs(OtherDoc),
    <<"streams?p=&t=&m=10&c=">> = href(OtherDoc, <<"self">>),
    {ok, 200, _, MissingT} = request(Config, <<"GET">>, <<"/streams?p=nope&m=10">>),
    MissingTDoc = json:decode(MissingT),
    Pairs = feed_pairs(Doc),
    Pairs = feed_pairs(MissingTDoc),
    <<"streams?p=&t=&m=10&c=">> = href(MissingTDoc, <<"self">>),
    {ok, 200, _, MissingP} = request(Config, <<"GET">>, <<"/streams?t=s&m=10">>),
    MissingPDoc = json:decode(MissingP),
    Pairs = feed_pairs(Doc),
    Pairs = feed_pairs(MissingPDoc),
    <<"streams?p=&t=s&m=10&c=">> = href(MissingPDoc, <<"self">>).

%% One next. Its `c` is the page token, not the token the client
%% just sent. Self still uses the request token. A past-the-end page
%% token is `<<"0">>`, and that key is not omitted.
next_uses_page_token(Config) ->
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, <<"s1">>, 1),
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, <<"s2">>, 1),
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, <<"s3">>, 1),
    {ok, 200, Headers, Body} = request(Config, <<"GET">>, <<"/streams?m=1&c=0">>),
    assert_ok_list(Config, Headers, Body),
    Doc = json:decode(Body),
    [{<<"streams/s1">>, <<"s1">>}] = feed_pairs(Doc),
    <<"streams?p=&t=&m=1&c=0">> = href(Doc, <<"self">>),
    Next = link(Doc, <<"next">>),
    true = is_map(Next),
    PageToken = maps:get(<<"continuationToken">>, Doc),
    PageToken = query_value(maps:get(<<"href">>, Next), <<"c">>),
    true = PageToken =/= <<"0">>,
    {ok, 200, _, NextBody} = request(Config, <<"GET">>, <<"/", (maps:get(<<"href">>, Next))/binary>>),
    NextDoc = json:decode(NextBody),
    [{<<"streams/s2">>, <<"s2">>}] = feed_pairs(NextDoc),
    <<"1">> = query_value(href(NextDoc, <<"self">>), <<"c">>),
    Advanced = maps:get(<<"continuationToken">>, NextDoc),
    Advanced = query_value(href(NextDoc, <<"next">>), <<"c">>),
    true = Advanced =/= <<"1">>,
    true = is_map(link(NextDoc, <<"next">>)),
    {ok, 200, _, EmptyBody} = request(Config, <<"GET">>, <<"/streams?m=1&c=99">>),
    Empty = json:decode(EmptyBody),
    [] = feeds(Empty),
    <<"0">> = maps:get(<<"continuationToken">>, Empty),
    <<"0">> = query_value(href(Empty, <<"next">>), <<"c">>),
    <<"99">> = query_value(href(Empty, <<"self">>), <<"c">>),
    true = is_map(link(Empty, <<"next">>)).

%% `m =< 0` is 400 before the store call. A positive `m` is not
%% capped at 100. Unparseable `m` is 100.
max_count(Config) ->
    {ok, 200, _, Unparsed} = request(Config, <<"GET">>, <<"/streams?m=abc">>),
    <<"streams?p=&t=&m=100&c=">> = href(json:decode(Unparsed), <<"self">>),
    lists:foreach(
        fun(N) ->
            Id = <<"s", (integer_to_binary(N))/binary>>,
            {ok, _} = sql_stream_store_hal_fixture:write_n(Config, Id, 1)
        end,
        lists:seq(1, 101)
    ),
    {ok, 200, Headers, Body} = request(Config, <<"GET">>, <<"/streams?m=101">>),
    assert_ok_list(Config, Headers, Body),
    Doc = json:decode(Body),
    <<"streams?p=&t=&m=101&c=">> = href(Doc, <<"self">>),
    101 = length(feeds(Doc)),
    ok = sql_stream_store:dispose(sql_stream_store_hal_fixture:store(Config)),
    {ok, 400, ZeroHeaders, ZeroBody} = request(Config, <<"GET">>, <<"/streams?m=0">>),
    assert_bad_max(Config, ZeroHeaders, ZeroBody),
    {ok, 400, NegHeaders, NegBody} = request(Config, <<"GET">>, <<"/streams?m=-1">>),
    assert_bad_max(Config, NegHeaders, NegBody).

%% List-link query values are percent-encoded. Unreserved characters
%% stay as written. `a/b` and `100%` round-trip. This is not the
%% stream-id `%252f` encoding.
list_link_encoding(Config) ->
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, <<"a/b">>, 1),
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, <<"100%">>, 1),
    {ok, 200, _, SlashBody} = request(Config, <<"GET">>, <<"/streams?p=a/b&t=s&m=10">>),
    Slash = json:decode(SlashBody),
    <<"streams?p=a%2fb&t=s&m=10&c=">> = href(Slash, <<"self">>),
    [{<<"streams/a%252fb">>, <<"a/b">>}] = feed_pairs(Slash),
    {ok, 200, _, SlashAgain} = request(Config, <<"GET">>, <<"/", (href(Slash, <<"self">>))/binary>>),
    SlashPairs = feed_pairs(Slash),
    SlashPairs = feed_pairs(json:decode(SlashAgain)),
    {ok, 200, _, PercentBody} = request(Config, <<"GET">>, <<"/streams?p=100%25&t=s&m=10">>),
    Percent = json:decode(PercentBody),
    <<"streams?p=100%25&t=s&m=10&c=">> = href(Percent, <<"self">>),
    [{<<"streams/100%25">>, <<"100%">>}] = feed_pairs(Percent),
    {ok, 200, _, PercentAgain} = request(
        Config,
        <<"GET">>,
        <<"/", (href(Percent, <<"self">>))/binary>>
    ),
    PercentPairs = feed_pairs(Percent),
    PercentPairs = feed_pairs(json:decode(PercentAgain)),
    <<"a">> = query_value(<<"streams?p=a&t=s&m=10&c=">>, <<"p">>),
    <<"streams?p=a&t=s&m=10&c=">> = href(json:decode(element(4, request(
        Config,
        <<"GET">>,
        <<"/streams?p=a&t=s&m=10">>
    ))), <<"self">>).

%% POST is 405 with Allowed and Allow. OPTIONS is the CORS response,
%% not 404. GET has no CORS headers.
methods(Config) ->
    {ok, 405, Denied, <<>>} = request(Config, <<"POST">>, <<"/streams">>),
    <<"GET,OPTIONS,HEAD">> = header(<<"allowed">>, Denied),
    <<"GET,OPTIONS,HEAD">> = header(<<"allow">>, Denied),
    nomatch = binary:match(header(<<"allowed">>, Denied), <<" ">>),
    false = has_header(<<"access-control-allow-origin">>, Denied),
    false = has_header(<<"access-control-allow-methods">>, Denied),
    false = has_header(<<"access-control-allow-headers">>, Denied),
    <<"0">> = header(<<"content-length">>, Denied),
    {ok, 200, Options, <<>>} = request(Config, <<"OPTIONS">>, <<"/streams">>),
    <<"GET,OPTIONS,HEAD">> = header(<<"access-control-allow-methods">>, Options),
    <<"Content-Type,X-Requested-With,Authorization">> =
        header(<<"access-control-allow-headers">>, Options),
    <<"*">> = header(<<"access-control-allow-origin">>, Options),
    false = has_header(<<"allowed">>, Options),
    false = has_header(<<"allow">>, Options),
    <<"0">> = header(<<"content-length">>, Options),
    {ok, 200, GetHeaders, GetBody} = request(Config, <<"GET">>, <<"/streams">>),
    false = has_header(<<"access-control-allow-origin">>, GetHeaders),
    false = has_header(<<"access-control-allow-methods">>, GetHeaders),
    false = has_header(<<"access-control-allow-headers">>, GetHeaders),
    assert_relative(Config, GetHeaders, GetBody).

assert_ok_list(Config, Headers, Body) ->
    <<"application/hal+json">> = header(<<"content-type">>, Headers),
    nomatch = binary:match(header(<<"content-type">>, Headers), <<"charset">>),
    false = has_header(<<"etag">>, Headers),
    false = has_header(<<"cache-control">>, Headers),
    false = has_header(<<"location">>, Headers),
    false = has_header(<<"transfer-encoding">>, Headers),
    Length = integer_to_binary(byte_size(Body)),
    Length = header(<<"content-length">>, Headers),
    assert_relative(Config, Headers, Body).

assert_bad_max(Config, Headers, Body) ->
    <<"application/hal+json">> = header(<<"content-type">>, Headers),
    nomatch = binary:match(header(<<"content-type">>, Headers), <<"charset">>),
    Length = integer_to_binary(byte_size(Body)),
    Length = header(<<"content-length">>, Headers),
    #{
        <<"type">> := <<"ArgumentException">>,
        <<"title">> := <<"Bad format.">>,
        <<"detail">> := <<"'m' must be greater than 0.">>
    } = json:decode(Body),
    assert_relative(Config, Headers, Body).

assert_feed_shape(Feed) ->
    [<<"_links">>] = maps:keys(Feed),
    Links = maps:get(<<"_links">>, Feed),
    FeedLink = maps:get(<<"streamStore:feed">>, Links),
    Self = maps:get(<<"self">>, Links),
    FeedHref = maps:get(<<"href">>, FeedLink),
    FeedHref = maps:get(<<"href">>, Self),
    FeedTitle = maps:get(<<"title">>, FeedLink),
    FeedTitle = maps:get(<<"title">>, Self),
    assert_curies(maps:get(<<"curies">>, Links), <<>>).

assert_curies(Curies, Prefix) ->
    Expected = <<Prefix/binary, "docs/{rel}">>,
    Expected = maps:get(<<"href">>, Curies),
    true = maps:get(<<"templated">>, Curies),
    <<"text/markdown">> = maps:get(<<"type">>, Curies),
    <<"streamStore">> = maps:get(<<"name">>, Curies),
    <<"en">> = maps:get(<<"hreflang">>, Curies),
    <<"Documentation">> = maps:get(<<"title">>, Curies).

assert_relative(Config, Headers, Body) ->
    Port = integer_to_binary(sql_stream_store_hal_fixture:port(Config)),
    assert_no_absolute(Port, Body),
    case has_header(<<"location">>, Headers) of
        true ->
            assert_no_absolute(Port, header(<<"location">>, Headers));
        false ->
            ok
    end.

assert_no_absolute(Port, Bin) ->
    nomatch = binary:match(Bin, <<"://">>),
    nomatch = binary:match(Bin, <<"127.0.0.1">>),
    nomatch = binary:match(Bin, <<":", Port/binary>>).

feeds(Doc) ->
    maps:get(<<"streamStore:feed">>, maps:get(<<"_embedded">>, Doc)).

feed_pairs(Doc) ->
    [
        {
            maps:get(<<"href">>, maps:get(<<"streamStore:feed">>, maps:get(<<"_links">>, Feed))),
            maps:get(<<"title">>, maps:get(<<"streamStore:feed">>, maps:get(<<"_links">>, Feed)))
        }
     || Feed <- feeds(Doc)
    ].

link(Doc, Rel) ->
    maps:get(Rel, maps:get(<<"_links">>, Doc)).

href(Doc, Rel) ->
    maps:get(<<"href">>, link(Doc, Rel)).

templated(Link) ->
    maps:get(<<"templated">>, Link, false).

query_value(Href, Key) ->
    Query = case binary:split(Href, <<"?">>) of
        [_, Q] ->
            Q;
        _ ->
            error({no_query, Href})
    end,
    case lists:keyfind(Key, 1, [pair(Part) || Part <- binary:split(Query, <<"&">>, [global])]) of
        {_, Value} ->
            Value;
        false ->
            error({missing_query, Key, Href})
    end.

pair(Part) ->
    case binary:split(Part, <<"=">>) of
        [Key, Value] ->
            {Key, Value};
        [Key] ->
            {Key, <<>>}
    end.

request(Config, Method, Path) ->
    request(Config, Method, Path, []).

request(Config, Method, Path, Headers) ->
    sql_stream_store_hal_fixture:request(Config, Method, Path, Headers).

header(Name, Headers) ->
    sql_stream_store_hal_fixture:header(Name, Headers).

has_header(Name, Headers) ->
    sql_stream_store_hal_fixture:has_header(Name, Headers).
