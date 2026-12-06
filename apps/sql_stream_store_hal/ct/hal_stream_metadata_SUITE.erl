%%%-------------------------------------------------------------------
%% @doc Port of `StreamMetadataTests`.
%%
%% Does not follow redirects. One new in-memory store and one listener
%% on port 0 per testcase. Theory rows each get another store, because
%% a shared store would leak metadata. Link checks match rel, href,
%% and title. Expected hrefs are the C# assertion after `Links`
%% resolves them against `/streams/a-stream/metadata`. Prefix is
%% `../../`. An absolute URL fails. The port must not appear.
%%
%% The 404 omits null max age, max count, and metadata JSON. Newtonsoft
%% reads a missing key as null. This suite asserts absence, not a JSON
%% null.
%%
%% A 409 does not append a second metadata message. Do not send HTTP
%% for a `$` id, and do not read `$$` ++ id. The public read rejects
%% that id. The contract is `get_stream_metadata`: version is still 0
%% and `metadataJson` is still the first object. Messages of that
%% metadata stream are also counted on the all-stream, which the store
%% already allows. The count is `expectedVersions` length minus 1.
%% @end
%%%-------------------------------------------------------------------

%% Not `stream_metadata_SUITE`. Postgres and MySQL already export that
%% module. An umbrella code path loads theirs, so this file would run
%% the store suite.
-module(hal_stream_metadata_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    get_metadata_when_metadata_stream_does_not_exist/1,
    get_metadata_when_metadata_stream_does_exist/1,
    set_metadata/1,
    set_wrong_expected_version/1
]).

-define(STREAM, <<"a-stream">>).
-define(PREFIX, <<"../../">>).
-define(PATH, <<"/streams/a-stream/metadata">>).

suite() ->
    [{timetrap, {seconds, 120}}].

all() ->
    [
        get_metadata_when_metadata_stream_does_not_exist,
        get_metadata_when_metadata_stream_does_exist,
        set_metadata,
        set_wrong_expected_version
    ].

init_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:init(Config).

end_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:finish(Config).

get_metadata_when_metadata_stream_does_not_exist(Config) ->
    {ok, 404, Headers, Body} = get_metadata(Config),
    assert_hal_json(Headers),
    <<"\"-1\"">> = header(<<"etag">>, Headers),
    false = has_header(<<"cache-control">>, Headers),
    assert_no_port(Config, Body),
    nomatch = binary:match(Body, <<":null">>),
    Resource = json:decode(Body),
    ?STREAM = maps:get(<<"streamId">>, Resource),
    -1 = maps:get(<<"metadataStreamVersion">>, Resource),
    false = maps:is_key(<<"maxAge">>, Resource),
    false = maps:is_key(<<"maxCount">>, Resource),
    false = maps:is_key(<<"metadataJson">>, Resource),
    assert_links(Config, Body, get_links()),
    assert_schema(Body).

get_metadata_when_metadata_stream_does_exist(Config) ->
    {ok, 200, PostHeaders, PostBody} = post(Config, missing, <<"a-type">>),
    assert_hal_json(PostHeaders),
    false = has_header(<<"location">>, PostHeaders),
    assert_no_port(Config, PostBody),
    {ok, 200, Headers, Body} = get_metadata(Config),
    assert_hal_json(Headers),
    <<"\"0\"">> = header(<<"etag">>, Headers),
    false = has_header(<<"cache-control">>, Headers),
    assert_no_port(Config, Body),
    assert_state(Body, true),
    assert_links(Config, Body, get_links()),
    assert_schema(Body).

set_metadata(Config) ->
    {ok, 200, Headers, Body} = post(Config, missing, <<"a-type">>),
    assert_hal_json(Headers),
    false = has_header(<<"location">>, Headers),
    false = has_header(<<"etag">>, Headers),
    assert_no_port(Config, Body),
    assert_state(Body, false),
    assert_links(Config, Body, post_links()),
    false = maps:is_key(<<"streamStore:feed-browser">>, links(Body)),
    false = maps:is_key(<<"_embedded">>, json:decode(Body)).

%% `[no-stream, no-stream]` and `[no-stream, 2]`. The first write
%% succeeds. The last is 409 and does not append a second message.
set_wrong_expected_version(_Config) ->
    lists:foreach(
        fun(Versions) ->
            row(Versions, fun() -> set_wrong_expected_version_row(Versions) end)
        end,
        [
            [?EXPECTED_VERSION_NO_STREAM, ?EXPECTED_VERSION_NO_STREAM],
            [?EXPECTED_VERSION_NO_STREAM, 2]
        ]
    ).

set_wrong_expected_version_row(Versions) ->
    with_fixture(fun(Config) ->
        Last = lists:last(Versions),
        Setup = lists:droplast(Versions),
        lists:foreach(
            fun(Version) ->
                {ok, 200, Headers, Body} = post(Config, Version, <<"a-type">>),
                assert_hal_json(Headers),
                false = has_header(<<"location">>, Headers),
                assert_no_port(Config, Body)
            end,
            Setup
        ),
        {ok, 409, Headers, Body} = post(Config, Last, <<"another-type">>),
        assert_hal_json(Headers),
        false = has_header(<<"location">>, Headers),
        assert_conflict(Body, Last),
        assert_first_write_remains(Config, length(Versions) - 1)
    end).

assert_state(Body, WithVersion) ->
    Resource = json:decode(Body),
    ?STREAM = maps:get(<<"streamId">>, Resource),
    30 = maps:get(<<"maxAge">>, Resource),
    20 = maps:get(<<"maxCount">>, Resource),
    #{<<"type">> := <<"a-type">>} = maps:get(<<"metadataJson">>, Resource),
    case WithVersion of
        true ->
            0 = maps:get(<<"metadataStreamVersion">>, Resource);
        false ->
            false = maps:is_key(<<"metadataStreamVersion">>, Resource)
    end.

assert_first_write_remains(Config, ExpectedCount) ->
    {ok, Meta} = sql_stream_store:get_stream_metadata(store(Config), ?STREAM),
    0 = Meta#stream_metadata.metadata_stream_version,
    #{<<"type">> := <<"a-type">>} = json:decode(Meta#stream_metadata.metadata_json),
    %% All-stream keeps `$` messages. This is not a read of a `$` id.
    {ok, Page} = sql_stream_store:read_all_forwards(store(Config), 0, 2147483647, false),
    MetaId = <<"$$", ?STREAM/binary>>,
    Count = length([
        Message
     || Message <- Page#read_all_page.messages,
        Message#stream_message.stream_id =:= MetaId
    ]),
    ExpectedCount = Count.

assert_schema(Body) ->
    #{<<"_embedded">> := #{<<"streamStore:metadata">> := Schema}} = json:decode(Body),
    false = maps:is_key(<<"_links">>, Schema),
    {ok, File} = file:read_file(filename:join([
        code:priv_dir(sql_stream_store_hal),
        "schema",
        "metadata.schema.json"
    ])),
    Schema = json:decode(File).

assert_conflict(Body, Expected) ->
    #{
        <<"type">> := <<"WrongExpectedVersionException">>,
        <<"title">> := <<"Wrong expected version.">>,
        <<"detail">> := Detail
    } = json:decode(Body),
    ExpectedDetail = iolist_to_binary([
        <<"Append failed due to WrongExpectedVersion.Stream: ">>,
        ?STREAM,
        <<", Expected version: ">>,
        integer_to_binary(Expected)
    ]),
    ExpectedDetail = Detail.

get_links() ->
    post_links() ++ [
        {<<"streamStore:feed-browser">>, <<?PREFIX/binary, "streams{?p,t,m}">>, <<"Browse Streams">>}
    ].

post_links() ->
    [
        {<<"streamStore:index">>, ?PREFIX, <<"Index">>},
        {<<"streamStore:find">>, <<?PREFIX/binary, "streams/{streamId}">>, <<"Find a Stream">>},
        {<<"streamStore:metadata">>, <<?PREFIX/binary, "streams/a-stream/metadata">>, undefined},
        {<<"self">>, <<?PREFIX/binary, "streams/a-stream/metadata">>, undefined},
        {<<"streamStore:feed">>, <<?PREFIX/binary, "streams/a-stream">>, ?STREAM}
    ].

assert_links(Config, Body, Expected) ->
    Links = links(Body),
    assert_no_absolute(Config, Links),
    lists:foreach(
        fun({Rel, Href, Title}) ->
            assert_has_link(Links, Rel, Href, Title)
        end,
        Expected
    ).

links(Body) ->
    #{<<"_links">> := Links} = json:decode(Body),
    Links.

assert_no_absolute(Config, Links) ->
    Port = integer_to_binary(sql_stream_store_hal_fixture:port(Config)),
    maps:foreach(
        fun(_Rel, Value) ->
            lists:foreach(
                fun(Link) ->
                    Href = maps:get(<<"href">>, Link),
                    nomatch = binary:match(Href, <<"://">>),
                    nomatch = binary:match(Href, Port),
                    nomatch = binary:match(Href, <<"127.0.0.1">>)
                end,
                link_objects(Value)
            )
        end,
        Links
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

assert_hal_json(Headers) ->
    <<"application/hal+json">> = header(<<"content-type">>, Headers),
    nomatch = binary:match(header(<<"content-type">>, Headers), <<"charset">>).

%% The embedded schema contains `http://json-schema.org/...`. That
%% URL is the file. Do not treat it as an absolute link. The port
%% must still be absent.
assert_no_port(Config, Body) ->
    nomatch = binary:match(Body, integer_to_binary(sql_stream_store_hal_fixture:port(Config))).

get_metadata(Config) ->
    sql_stream_store_hal_fixture:request(Config, <<"GET">>, ?PATH).

post(Config, Version, Type) ->
    sql_stream_store_hal_client:request(
        sql_stream_store_hal_fixture:port(Config),
        <<"POST">>,
        ?PATH,
        version_header(Version) ++ [{<<"content-type">>, <<"application/json">>}],
        metadata_body(Type)
    ).

%% Newtonsoft indented `JObject.ToString()`. The server parses it.
%% Stored JSON is compact and is compared as an object.
metadata_body(Type) ->
    iolist_to_binary([
        "{\n",
        "  \"maxAge\": 30,\n",
        "  \"maxCount\": 20,\n",
        "  \"metadataJson\": {\n",
        "    \"type\": \"", Type, "\"\n",
        "  }\n",
        "}"
    ]).

version_header(missing) ->
    [];
version_header(Version) when is_integer(Version) ->
    [{<<"SSS-ExpectedVersion">>, integer_to_binary(Version)}].

header(Name, Headers) ->
    sql_stream_store_hal_fixture:header(Name, Headers).

has_header(Name, Headers) ->
    sql_stream_store_hal_fixture:has_header(Name, Headers).

store(Config) ->
    sql_stream_store_hal_fixture:store(Config).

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
