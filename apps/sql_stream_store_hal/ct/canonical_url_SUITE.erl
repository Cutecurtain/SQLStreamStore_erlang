%%%-------------------------------------------------------------------
%% @doc Port of `CanonicalUrlTests`.
%%
%% The 188 rows are the C# generator, not a handwritten list. Permute
%% `d=f|d=b`, `m=20`, `e=1|e=0`, `p=0`. 24 orders. Drop the one request
%% that already equals the canonical string when `e=1`. `e=0` never
%% equals, because canonical omits `e`. 23 + 23 + 24 + 24 for `/stream`,
%% the same again with `Location` prefixed by `../streams/a-stream`.
%%
%% The C# backwards canonical URI is built with `Position.Start` /
%% `StreamVersion.Start`, which is 0, not -1. Those rows request `p=0`,
%% so Location keeps `p=0`. The commented uppercase query rows stay
%% unrun. This suite does not follow redirects.
%% @end
%%%-------------------------------------------------------------------

-module(canonical_url_SUITE).

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([non_canonical_uri/1]).

-define(STREAM_ID, <<"a-stream">>).

suite() ->
    [{timetrap, {seconds, 180}}].

all() ->
    [non_canonical_uri].

init_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:init(Config).

end_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:finish(Config).

non_canonical_uri(_Config) ->
    Rows = non_canonical_rows(),
    188 = length(Rows),
    ct:pal("canonical rows ~p", [length(Rows)]),
    lists:foreach(
        fun(Row) ->
            row(Row, fun() -> non_canonical_row(Row) end)
        end,
        Rows
    ).

non_canonical_row({Request, Expected}) ->
    with_fixture(fun(Config) ->
        {ok, 308, Headers, Body} = sql_stream_store_hal_fixture:request(Config, <<"GET">>, Request),
        <<>> = Body,
        false = sql_stream_store_hal_fixture:has_header(<<"content-type">>, Headers),
        Expected = sql_stream_store_hal_fixture:header(<<"location">>, Headers),
        nomatch = binary:match(Expected, <<"://">>)
    end).

%% `GetPermutations` of the four parameter strings, then drop a query
%% the canonical URI already ends with. Expected locations use p=0 for
%% both directions, matching `LinkFormatter` called with `Position.Start`.
non_canonical_rows() ->
    lists:append([
        rows(all, Forward, Prefetch)
     || Prefetch <- [true, false], Forward <- [true, false]
    ]) ++ lists:append([
        rows(stream, Forward, Prefetch)
     || Prefetch <- [true, false], Forward <- [true, false]
    ]).

rows(Kind, Forward, Prefetch) ->
    Canonical = canonical_uri(Kind, Forward, Prefetch),
    [
        {request_uri(Kind, Query), Canonical}
     || Query <- query_strings(Forward, Prefetch),
        not ends_with(Canonical, <<"?", Query/binary>>)
    ].

query_strings(Forward, Prefetch) ->
    Parameters = [
        <<"d=", (case Forward of true -> <<"f">>; false -> <<"b">> end)/binary>>,
        <<"m=20">>,
        <<"e=", (case Prefetch of true -> <<"1">>; false -> <<"0">> end)/binary>>,
        <<"p=0">>
    ],
    [iolist_to_binary(lists:join(<<"&">>, Perm)) || Perm <- permutations(Parameters)].

permutations([]) ->
    [[]];
permutations(Items) ->
    [[Item | Rest] || Item <- Items, Rest <- permutations(Items -- [Item])].

canonical_uri(all, Forward, Prefetch) ->
    <<"stream?", (canonical_query(Forward, Prefetch))/binary>>;
canonical_uri(stream, Forward, Prefetch) ->
    <<"../streams/", ?STREAM_ID/binary, "?", (canonical_query(Forward, Prefetch))/binary>>.

%% `LinkFormatter` with position 0, not the backwards default -1.
canonical_query(Forward, Prefetch) ->
    Direction = case Forward of
        true ->
            <<"f">>;
        false ->
            <<"b">>
    end,
    Base = <<"d=", Direction/binary, "&p=0&m=20">>,
    case Prefetch of
        true ->
            <<Base/binary, "&e=1">>;
        false ->
            Base
    end.

request_uri(all, Query) ->
    <<"stream?", Query/binary>>;
request_uri(stream, Query) ->
    <<"streams/", ?STREAM_ID/binary, "?", Query/binary>>.

ends_with(Bin, Suffix) ->
    Size = byte_size(Suffix),
    byte_size(Bin) >= Size andalso binary:part(Bin, byte_size(Bin) - Size, Size) =:= Suffix.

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
