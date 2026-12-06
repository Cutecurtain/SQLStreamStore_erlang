%%%-------------------------------------------------------------------
%% @doc Port of `AllStreamMessageTests`.
%%
%% Does not follow redirects. There is no query and no 308. Link
%% checks match rel, href, and title. Expected hrefs are the C#
%% assertion after `Links` resolves them against `/stream/0`. Prefix
%% is `../`. An absolute URL fails. The port must not appear.
%%
%% A missing `/stream/0` still links to `stream/0` with title `@0`.
%% A missing other position uses that position. Do not copy the gap
%% that links every miss to `stream/0`.
%% @end
%%%-------------------------------------------------------------------

-module(all_stream_message_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    read_single_message_all_stream/1,
    read_single_message_does_not_exist_all_stream/1,
    read_missing_position_uses_requested_position/1
]).

-define(STREAM, <<"a-stream">>).
-define(PREFIX, <<"../">>).
-define(FEED, <<"../stream?d=b&p=-1&m=20">>).

suite() ->
    [{timetrap, {seconds, 60}}].

all() ->
    [
        read_single_message_all_stream,
        read_single_message_does_not_exist_all_stream,
        read_missing_position_uses_requested_position
    ].

init_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:init(Config).

end_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:finish(Config).

read_single_message_all_stream(Config) ->
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, ?STREAM, 1),
    {ok, 200, Headers, Body} = request(Config, <<"GET">>, <<"/stream/0">>),
    false = has_header(<<"etag">>, Headers),
    false = has_header(<<"cache-control">>, Headers),
    <<"application/hal+json">> = header(<<"content-type">>, Headers),
    assert_links(Body, found_links()),
    Resource = json:decode(Body),
    #{
        <<"messageId">> := MessageId,
        <<"streamId">> := ?STREAM,
        <<"streamVersion">> := 0,
        <<"position">> := 0,
        <<"type">> := <<"type">>,
        <<"payload">> := #{},
        <<"metadata">> := #{},
        <<"createdUtc">> := Created
    } = Resource,
    true = is_integer(maps:get(<<"position">>, Resource)),
    true = is_integer(maps:get(<<"streamVersion">>, Resource)),
    true = is_binary(Created),
    true = binary:last(Created) =:= $Z,
    MessageId = stored_id(Config),
    false = maps:is_key(<<"_embedded">>, Resource).

read_single_message_does_not_exist_all_stream(Config) ->
    {ok, 404, Headers, Body} = request(Config, <<"GET">>, <<"/stream/0">>),
    false = has_header(<<"etag">>, Headers),
    false = has_header(<<"cache-control">>, Headers),
    assert_links(Body, missing_links(0)),
    Resource = json:decode(Body),
    false = maps:is_key(<<"messageId">>, Resource),
    false = maps:is_key(<<"streamId">>, Resource),
    false = maps:is_key(<<"streamVersion">>, Resource),
    false = maps:is_key(<<"position">>, Resource),
    false = maps:is_key(<<"_embedded">>, Resource).

%% Not a ported row. C# links every miss to `stream/0` with title `@0`.
%% `/stream/5` must use 5.
read_missing_position_uses_requested_position(Config) ->
    {ok, 404, Headers, Body} = request(Config, <<"GET">>, <<"/stream/5">>),
    false = has_header(<<"etag">>, Headers),
    false = has_header(<<"cache-control">>, Headers),
    <<"application/hal+json">> = header(<<"content-type">>, Headers),
    assert_links(Body, missing_links(5)),
    Resource = json:decode(Body),
    false = maps:is_key(<<"position">>, Resource),
    nomatch = binary:match(maps:get(<<"href">>, hal_link(Resource, <<"streamStore:message">>)), <<"stream/0">>).

found_links() ->
    [
        {<<"streamStore:find">>, <<?PREFIX/binary, "streams/{streamId}">>, <<"Find a Stream">>},
        {<<"streamStore:index">>, ?PREFIX, <<"Index">>},
        {<<"streamStore:feed-browser">>, <<?PREFIX/binary, "streams{?p,t,m}">>, <<"Browse Streams">>},
        {<<"streamStore:message">>, <<?PREFIX/binary, "stream/0">>, <<"a-stream@0">>},
        {<<"self">>, <<?PREFIX/binary, "stream/0">>, <<"a-stream@0">>},
        {<<"streamStore:feed">>, ?FEED, undefined}
    ].

missing_links(Position) ->
    Href = <<?PREFIX/binary, "stream/", (integer_to_binary(Position))/binary>>,
    Title = <<"@", (integer_to_binary(Position))/binary>>,
    [
        {<<"streamStore:message">>, Href, Title},
        {<<"self">>, Href, Title},
        {<<"streamStore:feed">>, ?FEED, undefined}
    ].

stored_id(Config) ->
    {ok, Page} = sql_stream_store:read_all_forwards(
        sql_stream_store_hal_fixture:store(Config),
        ?POSITION_START,
        1,
        false
    ),
    [Message] = Page#read_all_page.messages,
    Message#stream_message.message_id.

hal_link(Resource, Rel) ->
    Links = maps:get(<<"_links">>, Resource),
    case maps:get(Rel, Links) of
        [First | _] ->
            First;
        Object when is_map(Object) ->
            Object
    end.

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

request(Config, Method, Path) ->
    sql_stream_store_hal_fixture:request(Config, Method, Path).

header(Name, Headers) ->
    sql_stream_store_hal_fixture:header(Name, Headers).

has_header(Name, Headers) ->
    sql_stream_store_hal_fixture:has_header(Name, Headers).
