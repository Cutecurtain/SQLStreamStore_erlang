%%%-------------------------------------------------------------------
%% @doc Port of `StreamMessageTests`.
%%
%% Does not follow redirects. A found version `-1` is 307, Location
%% is the version digits only, and this client returns that 307
%% rather than the message.
%%
%% Link checks match rel, href, and title. Expected hrefs are the C#
%% assertion after `Links` resolves them against `/streams/a-stream/0`.
%% Prefix is `../../`. An absolute URL fails. The port must not appear.
%% @end
%%%-------------------------------------------------------------------

-module(stream_message_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    read_single_message_stream/1,
    read_single_message_does_not_exist_stream/1,
    delete_single_message_by_version/1,
    delete_single_message_by_message_id/1,
    read_version_end_found_is_307/1
]).

-define(STREAM, <<"a-stream">>).
-define(PREFIX, <<"../../">>).

suite() ->
    [{timetrap, {seconds, 60}}].

all() ->
    [
        read_single_message_stream,
        read_single_message_does_not_exist_stream,
        delete_single_message_by_version,
        delete_single_message_by_message_id,
        read_version_end_found_is_307
    ].

init_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:init(Config).

end_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:finish(Config).

read_single_message_stream(Config) ->
    {ok, Result} = sql_stream_store_hal_fixture:write_n(Config, ?STREAM, 1),
    {ok, 200, Headers, Body} = request(Config, <<"GET">>, <<"/streams/a-stream/0">>),
    Expected = quoted(Result#append_result.current_version),
    Expected = header(<<"etag">>, Headers),
    <<"max-age=31536000">> = header(<<"cache-control">>, Headers),
    <<"application/hal+json">> = header(<<"content-type">>, Headers),
    nomatch = binary:match(header(<<"content-type">>, Headers), <<"charset">>),
    assert_links(Body, found_links()),
    Resource = json:decode(Body),
    MessageId = stored_id(Config),
    #{
        <<"messageId">> := MessageId,
        <<"streamId">> := ?STREAM,
        <<"streamVersion">> := 0,
        <<"position">> := 0,
        <<"type">> := <<"type">>,
        <<"payload">> := #{},
        <<"metadata">> := #{},
        <<"createdUtc">> := Created,
        <<"_embedded">> := #{<<"streamStore:delete-message">> := Schema}
    } = Resource,
    true = is_integer(maps:get(<<"streamVersion">>, Resource)),
    true = is_integer(maps:get(<<"position">>, Resource)),
    true = is_binary(Created),
    true = binary:last(Created) =:= $Z,
    nomatch = binary:match(Created, <<"+">>),
    true = is_map(Schema),
    <<"Delete Stream Message">> = maps:get(<<"title">>, Schema),
    false = maps:is_key(<<"_links">>, Schema),
    false = is_list(Schema).

read_single_message_does_not_exist_stream(Config) ->
    {ok, 404, Headers, Body} = request(Config, <<"GET">>, <<"/streams/a-stream/0">>),
    false = has_header(<<"etag">>, Headers),
    false = has_header(<<"cache-control">>, Headers),
    assert_links(Body, missing_links()),
    %% The ported assertion does not read these. Emit them anyway.
    #{<<"streamId">> := ?STREAM, <<"streamVersion">> := 0} = json:decode(Body),
    false = maps:is_key(<<"_embedded">>, json:decode(Body)),
    false = maps:is_key(<<"messageId">>, json:decode(Body)).

delete_single_message_by_version(Config) ->
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, ?STREAM, 1),
    {ok, 204, Headers, <<>>} = request(Config, <<"DELETE">>, <<"/streams/a-stream/0">>),
    true = has_header(<<"content-length">>, Headers),
    <<"0">> = header(<<"content-length">>, Headers),
    {ok, 404, GetHeaders, _Body} = request(Config, <<"GET">>, <<"/streams/a-stream/0">>),
    false = has_header(<<"etag">>, GetHeaders).

delete_single_message_by_message_id(Config) ->
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, ?STREAM, 1),
    MessageId = stored_id(Config),
    {ok, 204, Headers, <<>>} = request(
        Config,
        <<"DELETE">>,
        <<"/streams/a-stream/", MessageId/binary>>
    ),
    true = has_header(<<"content-length">>, Headers),
    <<"0">> = header(<<"content-length">>, Headers),
    {ok, 404, GetHeaders, _Body} = request(Config, <<"GET">>, <<"/streams/a-stream/0">>),
    false = has_header(<<"etag">>, GetHeaders).

%% Not a ported row. The client must not follow 307. Location is the
%% found version's digits, no slash. A miss is 404, not 307.
read_version_end_found_is_307(Config) ->
    {ok, 404, MissHeaders, MissBody} = request(Config, <<"GET">>, <<"/streams/missing/-1">>),
    false = has_header(<<"etag">>, MissHeaders),
    false = has_header(<<"location">>, MissHeaders),
    #{<<"streamId">> := <<"missing">>, <<"streamVersion">> := -1} = json:decode(MissBody),
    {ok, Result} = sql_stream_store_hal_fixture:write_n(Config, ?STREAM, 4),
    Version = Result#append_result.current_version,
    {ok, 307, Headers, <<>>} = request(Config, <<"GET">>, <<"/streams/a-stream/-1">>),
    Location = integer_to_binary(Version),
    Location = header(<<"location">>, Headers),
    nomatch = binary:match(Location, <<"/">>),
    nomatch = binary:match(Location, <<"://">>),
    false = has_header(<<"content-type">>, Headers),
    <<"0">> = header(<<"content-length">>, Headers).

found_links() ->
    message_links(true).

missing_links() ->
    message_links(false).

message_links(Found) ->
    Base = <<?PREFIX/binary, "streams/a-stream">>,
    [
        {<<"streamStore:index">>, ?PREFIX, <<"Index">>},
        {<<"streamStore:find">>, <<?PREFIX/binary, "streams/{streamId}">>, <<"Find a Stream">>},
        {<<"streamStore:feed-browser">>, <<?PREFIX/binary, "streams{?p,t,m}">>, <<"Browse Streams">>},
        {<<"self">>, <<Base/binary, "/0">>, <<"a-stream@0">>},
        {<<"first">>, <<Base/binary, "/0">>, undefined},
        {<<"last">>, <<Base/binary, "/-1">>, undefined},
        {<<"streamStore:feed">>, <<Base/binary, "?d=b&p=-1&m=20">>, ?STREAM},
        {<<"streamStore:message">>, <<Base/binary, "/0">>, <<"a-stream@0">>}
    ] ++ next(Found, Base).

next(true, Base) ->
    [{<<"next">>, <<Base/binary, "/1">>, undefined}];
next(false, _Base) ->
    [].

stored_id(Config) ->
    {ok, Page} = sql_stream_store:read_stream_forwards(
        sql_stream_store_hal_fixture:store(Config),
        ?STREAM,
        ?STREAM_VERSION_START,
        1,
        false
    ),
    [Message] = Page#read_stream_page.messages,
    Message#stream_message.message_id.

quoted(N) ->
    <<"\"", (integer_to_binary(N))/binary, "\"">>.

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
