%%%-------------------------------------------------------------------
%% @doc Port of `StreamNavigationTests`.
%%
%% Follows redirects. Link checks match rel, href, and title only.
%% They ignore extra links, link order, type, templated, and embedded
%% messages. Expected hrefs are the C# assertion after `Links` resolves
%% them against the request URI of the followed response. An absolute
%% URL fails. A trailing slash changes the depth and fails.
%% @end
%%%-------------------------------------------------------------------

-module(stream_navigation_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    read_head_link_no_messages/1,
    read_head_link_when_multiple_pages/1,
    read_first_link/1,
    read_first_link_when_multiple_pages/1,
    read_stream_should_include_the_last_position_and_version/1
]).

-define(STREAM_ID, <<"a-stream">>).
-define(FIRST, <<"d=f&p=0&m=20">>).
-define(LAST, <<"d=b&p=-1&m=20">>).

suite() ->
    [{timetrap, {seconds, 60}}].

all() ->
    [
        read_head_link_no_messages,
        read_head_link_when_multiple_pages,
        read_first_link,
        read_first_link_when_multiple_pages,
        read_stream_should_include_the_last_position_and_version
    ].

init_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:init(Config).

end_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:finish(Config).

read_head_link_no_messages(_Config) ->
    lists:foreach(
        fun({Path, Status}) ->
            row({no_messages, Path}, fun() ->
                with_fixture(fun(Config) ->
                    assert_page(Config, Path, <<>>, Status, ?LAST, undefined, undefined, etag_end(Path))
                end)
            end)
        end,
        [{<<"stream">>, 200}, {<<"streams/", ?STREAM_ID/binary>>, 404}]
    ).

read_head_link_when_multiple_pages(_Config) ->
    lists:foreach(
        fun(Path) ->
            row({multiple, Path}, fun() ->
                with_fixture(fun(Config) ->
                    {ok, Result} = sql_stream_store_hal_fixture:write_n(Config, ?STREAM_ID, 30),
                    assert_page(
                        Config,
                        Path,
                        <<>>,
                        200,
                        ?LAST,
                        <<"d=b&p=9&m=20">>,
                        undefined,
                        etag_result(Path, Result)
                    )
                end)
            end)
        end,
        [<<"stream">>, <<"streams/", ?STREAM_ID/binary>>]
    ).

read_first_link(_Config) ->
    lists:foreach(
        fun(Path) ->
            row({first, Path}, fun() ->
                with_fixture(fun(Config) ->
                    {ok, Result} = sql_stream_store_hal_fixture:write_n(Config, ?STREAM_ID, 10),
                    assert_page(Config, Path, ?FIRST, 200, ?FIRST, undefined, undefined, etag_result(Path, Result))
                end)
            end)
        end,
        [<<"stream">>, <<"streams/", ?STREAM_ID/binary>>]
    ).

read_first_link_when_multiple_pages(_Config) ->
    lists:foreach(
        fun(Path) ->
            row({first_multiple, Path}, fun() ->
                with_fixture(fun(Config) ->
                    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, ?STREAM_ID, 30),
                    assert_page(
                        Config,
                        Path,
                        ?FIRST,
                        200,
                        ?FIRST,
                        undefined,
                        <<"d=f&p=20&m=20">>,
                        undefined
                    )
                end)
            end)
        end,
        [<<"stream">>, <<"streams/", ?STREAM_ID/binary>>]
    ).

read_stream_should_include_the_last_position_and_version(Config) ->
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, ?STREAM_ID, 30),
    {ok, Page} = sql_stream_store:read_stream_forwards(
        sql_stream_store_hal_fixture:store(Config),
        ?STREAM_ID,
        ?STREAM_VERSION_START,
        10,
        false
    ),
    {ok, 200, _Headers, Body, Final} = sql_stream_store_hal_fixture:follow(
        Config,
        <<"GET">>,
        <<"/streams/a-stream">>
    ),
    <<"/streams/a-stream">> = request_path(Final),
    Resource = json:decode(Body),
    LastVersion = Page#read_stream_page.last_stream_version,
    LastPosition = Page#read_stream_page.last_stream_position,
    LastVersion = maps:get(<<"lastStreamVersion">>, Resource),
    LastPosition = maps:get(<<"lastStreamPosition">>, Resource).

assert_page(Config, Path, Query, Status, SelfQuery, Previous, Next, ETag) ->
    Request = case Query of
        <<>> ->
            Path;
        _ ->
            <<Path/binary, "?", Query/binary>>
    end,
    {ok, Status, Headers, Body, Final} = sql_stream_store_hal_fixture:follow(Config, <<"GET">>, Request),
    FinalPath = expected_final(Path),
    FinalPath = request_path(Final),
    assert_etag(ETag, Headers),
    %% Embedded schemas contain `http://json-schema.org`. Link hrefs are
    %% the absolute-URL check. They are relative.
    assert_links(Body, expected_links(Path, SelfQuery, Previous, Next)).

expected_final(<<"stream">>) ->
    <<"/stream">>;
expected_final(Path) ->
    <<"/", Path/binary>>.

assert_etag(undefined, _Headers) ->
    ok;
assert_etag(ETag, Headers) ->
    ETag = sql_stream_store_hal_fixture:header(<<"etag">>, Headers).

etag_end(<<"stream">>) ->
    quoted(?POSITION_END);
etag_end(_) ->
    quoted(?STREAM_VERSION_END).

etag_result(<<"stream">>, #append_result{current_position = Position}) ->
    quoted(Position);
etag_result(_, #append_result{current_version = Version}) ->
    quoted(Version).

quoted(N) ->
    <<"\"", (integer_to_binary(N))/binary, "\"">>.

%% Prefix comes from the followed request path. `/stream` is `""`.
%% `/streams/a-stream` is `../`. Href is that prefix plus the path the
%% C# test passed to `Links.Add`, which is the original path, not the
%% message path.
expected_links(Path, SelfQuery, Previous, Next) ->
    Prefix = prefix(Path),
    Title = stream_title(Path),
    Base = <<Prefix/binary, Path/binary>>,
    [
        {<<"streamStore:index">>, Prefix, <<"Index">>},
        {<<"streamStore:find">>, <<Prefix/binary, "streams/{streamId}">>, <<"Find a Stream">>},
        {<<"self">>, <<Base/binary, "?", SelfQuery/binary>>, Title},
        {<<"last">>, <<Base/binary, "?", ?LAST/binary>>, undefined},
        {<<"first">>, <<Base/binary, "?", ?FIRST/binary>>, undefined},
        {<<"streamStore:feed">>, <<Base/binary, "?", SelfQuery/binary>>, Title}
    ] ++ optional(<<"previous">>, Base, Previous) ++ optional(<<"next">>, Base, Next) ++ metadata(Prefix, Path).

prefix(<<"stream">>) ->
    <<>>;
prefix(_Path) ->
    <<"../">>.

stream_title(<<"stream">>) ->
    undefined;
stream_title(_) ->
    ?STREAM_ID.

optional(_Rel, _Base, undefined) ->
    [];
optional(Rel, Base, Query) ->
    [{Rel, <<Base/binary, "?", Query/binary>>, undefined}].

metadata(_Prefix, <<"stream">>) ->
    [];
metadata(Prefix, Path) ->
    [{<<"streamStore:metadata">>, <<Prefix/binary, Path/binary, "/metadata">>, undefined}].

assert_links(Body, Expected) ->
    #{<<"_links">> := Links} = json:decode(Body),
    lists:foreach(
        fun({Rel, Href, Title}) ->
            assert_has_link(Links, Rel, Href, Title)
        end,
        Expected
    ).

assert_has_link(Links, Rel, Href, Title) ->
    case lists:any(fun(Link) -> match_link(Link, Href, Title) end, link_objects(maps:get(Rel, Links, undefined))) of
        true ->
            ok;
        false ->
            error({missing_link, Rel, Href, Title, Links})
    end.

link_objects(undefined) ->
    [];
link_objects(List) when is_list(List) ->
    List;
link_objects(Object) when is_map(Object) ->
    [Object].

match_link(Link, Href, Title) ->
    maps:get(<<"href">>, Link, undefined) =:= Href andalso
        maps:get(<<"title">>, Link, undefined) =:= Title.

request_path(Target) ->
    case binary:split(Target, <<"?">>) of
        [Path, _Query] ->
            Path;
        [Path] ->
            Path
    end.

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
