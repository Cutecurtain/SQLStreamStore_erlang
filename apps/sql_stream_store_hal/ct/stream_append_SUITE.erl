%%%-------------------------------------------------------------------
%% @doc Port of `StreamAppendTests`.
%%
%% Each theory row gets a new in-memory store and a new listener.
%% xunit builds a new fixture per row. The testcase store is not the
%% row store. Requests and assertions match the C# rows. Indented
%% JSON is what Newtonsoft `ToString()` sends. Stored JSON is compared
%% as parsed objects.
%% @end
%%%-------------------------------------------------------------------

-module(stream_append_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    expected_version/1,
    wrong_expected_version/1,
    malformed_request_body/1,
    bad_expected_version/1,
    null_json_metadata/1
]).

-define(STREAM, <<"a-stream">>).
-define(LOCATION, <<"../streams/a-stream">>).

suite() ->
    [{timetrap, {seconds, 120}}].

all() ->
    [
        expected_version,
        wrong_expected_version,
        malformed_request_body,
        bad_expected_version,
        null_json_metadata
    ].

init_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:init(Config).

end_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:finish(Config).

%% Any, missing, and no-stream, each for a one-element object and a
%% two-element array. No-stream is 201 with a relative Location. The
%% others are 200 with no Location.
expected_version(_Config) ->
    Id1 = new_guid(),
    Id2 = new_guid(),
    Object = object_body(Id1),
    Array = array_body(Id1, Id2),
    Rows = [
        {any, Object, [Id1], 200, undefined},
        {missing, Object, [Id1], 200, undefined},
        {no_stream, Object, [Id1], 201, ?LOCATION},
        {any, Array, [Id1, Id2], 200, undefined},
        {missing, Array, [Id1, Id2], 200, undefined},
        {no_stream, Array, [Id1, Id2], 201, ?LOCATION}
    ],
    lists:foreach(
        fun(Row) ->
            row(Row, fun() -> expected_version_row(Row) end)
        end,
        Rows
    ).

expected_version_row({Version, Body, Ids, Status, Location}) ->
    with_fixture(fun(Config) ->
        Headers = version_header(Version) ++ [{<<"content-type">>, <<"text/plain; charset=utf-8">>}],
        {ok, Status, ResponseHeaders, _ResponseBody} = post(Config, Headers, Body),
        assert_location(Config, ResponseHeaders, Location),
        assert_appended(Config, Ids)
    end).

%% `[-3, -3]` and `[-3, 2]`. The last append is 409. Earlier appends
%% stay. Content-Type is exactly `application/hal+json`, no charset.
wrong_expected_version(_Config) ->
    lists:foreach(
        fun(Versions) ->
            row(Versions, fun() -> wrong_expected_version_row(Versions) end)
        end,
        [[?EXPECTED_VERSION_NO_STREAM, ?EXPECTED_VERSION_NO_STREAM], [?EXPECTED_VERSION_NO_STREAM, 2]]
    ).

wrong_expected_version_row(Versions) ->
    with_fixture(fun(Config) ->
        Last = lists:last(Versions),
        Setup = lists:droplast(Versions),
        lists:foreach(
            fun(Version) ->
                {ok, _, _, _} = post(Config, version_headers(Version, <<"application/json">>), object_body(new_guid()))
            end,
            Setup
        ),
        {ok, 409, Headers, Body} = post(Config, version_headers(Last, <<"application/json">>), object_body(new_guid())),
        assert_hal_json(Headers),
        assert_conflict(Body, Last),
        {ok, Page} = read(Config, 2147483647),
        success = Page#read_stream_page.status,
        true = length(Setup) =:= length(Page#read_stream_page.messages)
    end).

%% The seven bodies. Status 400. No store write.
malformed_request_body(_Config) ->
    lists:foreach(
        fun(Body) ->
            row(Body, fun() -> malformed_row(Body) end)
        end,
        malformed_bodies()
    ).

malformed_row(Body) ->
    with_fixture(fun(Config) ->
        Headers = [
            {<<"content-type">>, <<"application/hal+json">>},
            {<<"content-length">>, integer_to_binary(iolist_size(Body))}
        ],
        {ok, 400, _Headers, _Response} = post(Config, Headers, Body),
        {ok, Page} = read(Config, 1),
        stream_not_found = Page#read_stream_page.status
    end).

%% Parsed int32 `=< -4` is 400. Not the C# random sample. Not
%% `2147483648`. That value is the quirk group.
bad_expected_version(_Config) ->
    lists:foreach(
        fun(Version) ->
            row(Version, fun() -> bad_expected_version_row(Version) end)
        end,
        [-4, -5, -2147483648]
    ).

bad_expected_version_row(Version) ->
    with_fixture(fun(Config) ->
        Body = iolist_to_binary([
            "{\"messageId\":\"",
            new_guid(),
            "\",\"jsonData\":{},\"type\":\"type\"}"
        ]),
        {ok, 400, Headers, Response} = post(Config, version_headers(Version, <<"application/hal+json">>), Body),
        assert_hal_json(Headers),
        assert_bad_expected(Response),
        {ok, Page} = read(Config, 1),
        stream_not_found = Page#read_stream_page.status
    end).

%% `jsonMetadata: null` is not an object. 400. The detail is the
%% improper-format sentence, with the index. The store has no new
%% message. A missing key is not this case.
null_json_metadata(Config) ->
    Body = iolist_to_binary([
        "{\"messageId\":\"",
        new_guid(),
        "\",\"type\":\"type\",\"jsonData\":{},\"jsonMetadata\":null}"
    ]),
    {ok, 400, ResponseHeaders, Response} = post(
        Config,
        [{<<"content-type">>, <<"application/hal+json">>}],
        Body
    ),
    assert_hal_json(ResponseHeaders),
    #{
        <<"type">> := <<"InvalidAppendRequestException">>,
        <<"title">> := <<"Bad format.">>,
        <<"detail">> := <<"'jsonMetadata' at index 0 was improperly formatted.">>
    } = json:decode(Response),
    {ok, Page} = read(Config, 1),
    stream_not_found = Page#read_stream_page.status.

assert_appended(Config, Ids) ->
    {ok, Page} = read(Config, 2147483647),
    success = Page#read_stream_page.status,
    Messages = Page#read_stream_page.messages,
    true = length(Ids) =:= length(Messages),
    lists:foreach(
        fun({Id, Message}) ->
            Id = Message#stream_message.message_id,
            <<"type">> = Message#stream_message.type,
            #{<<"property">> := <<"value">>} = json:decode(Message#stream_message.json_data),
            #{<<"property">> := <<"metaValue">>} = json:decode(Message#stream_message.json_metadata)
        end,
        lists:zip(Ids, Messages)
    ).

assert_location(_Config, Headers, undefined) ->
    false = sql_stream_store_hal_fixture:has_header(<<"location">>, Headers);
assert_location(Config, Headers, Expected) ->
    Expected = sql_stream_store_hal_fixture:header(<<"location">>, Headers),
    nomatch = binary:match(Expected, <<"://">>),
    nomatch = binary:match(Expected, <<"127.0.0.1">>),
    nomatch = binary:match(Expected, integer_to_binary(sql_stream_store_hal_fixture:port(Config))).

assert_hal_json(Headers) ->
    <<"application/hal+json">> = sql_stream_store_hal_fixture:header(<<"content-type">>, Headers),
    nomatch = binary:match(sql_stream_store_hal_fixture:header(<<"content-type">>, Headers), <<"charset">>).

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

assert_bad_expected(Body) ->
    #{
        <<"type">> := <<"WrongExpectedVersionException">>,
        <<"title">> := <<"Wrong expected version.">>,
        <<"detail">> := <<"Expected header 'SSS-ExpectedVersion' to have an expected version => -3.">>
    } = json:decode(Body).

version_header(missing) ->
    [];
version_header(any) ->
    version_header(?EXPECTED_VERSION_ANY);
version_header(no_stream) ->
    version_header(?EXPECTED_VERSION_NO_STREAM);
version_header(Version) when is_integer(Version) ->
    [{<<"SSS-ExpectedVersion">>, integer_to_binary(Version)}].

version_headers(Version, ContentType) ->
    version_header(Version) ++ [{<<"content-type">>, ContentType}].

object_body(Id) ->
    iolist_to_binary([
        "{\n",
        "  \"messageId\": \"", Id, "\",\n",
        "  \"type\": \"type\",\n",
        "  \"jsonData\": {\n",
        "    \"property\": \"value\"\n",
        "  },\n",
        "  \"jsonMetadata\": {\n",
        "    \"property\": \"metaValue\"\n",
        "  }\n",
        "}"
    ]).

array_body(Id1, Id2) ->
    iolist_to_binary(["[\n", object_body(Id1), ",\n", object_body(Id2), "\n]"]).

malformed_bodies() ->
    Id = new_guid(),
    Empty = <<"00000000-0000-0000-0000-000000000000">>,
    [
        <<>>,
        <<"{}">>,
        iolist_to_binary([
            "{\"messageId\":\"",
            Empty,
            "\",\"type\":\"type\",\"jsonData\":{\"property\":\"value\"},\"jsonMetadata\":{\"property\":\"metaValue\"}}"
        ]),
        <<"{\"type\":\"type\",\"jsonData\":{\"property\":\"value\"},\"jsonMetadata\":{\"property\":\"metaValue\"}}">>,
        iolist_to_binary([
            "{\"messageId\":\"",
            Id,
            "\",\"jsonData\":{\"property\":\"value\"},\"jsonMetadata\":{\"property\":\"metaValue\"}}"
        ]),
        iolist_to_binary([
            "{ \"messageId\": \"", Id, "\", \"type\": \"type\", \"jsonData\": { }"
        ]),
        iolist_to_binary([
            "{ \"messageId\": \"", Id, "\", \"type\": \"type\", \"jsonMetadata\": { }"
        ])
    ].

post(Config, Headers, Body) ->
    sql_stream_store_hal_client:request(
        sql_stream_store_hal_fixture:port(Config),
        <<"POST">>,
        <<"/streams/", ?STREAM/binary>>,
        Headers,
        iolist_to_binary(Body)
    ).

read(Config, Max) ->
    sql_stream_store:read_stream_forwards(store(Config), ?STREAM, 0, Max, true).

store(Config) ->
    proplists:get_value(store, Config).

with_fixture(Fun) ->
    Config = sql_stream_store_hal_fixture:init([]),
    try
        Fun(Config)
    after
        sql_stream_store_hal_fixture:finish(Config)
    end.

new_guid() ->
    <<A:32, B:16, C:16, D:16, E:48>> = crypto:strong_rand_bytes(16),
    iolist_to_binary(io_lib:format(
        "~8.16.0b-~4.16.0b-~4.16.0b-~4.16.0b-~12.16.0b",
        [A, B, C, D, E]
    )).

row(Label, Fun) ->
    try
        Fun()
    catch
        Class:Reason:Stack ->
            ct:pal("row ~p failed ~p:~p", [Label, Class, Reason]),
            erlang:raise(Class, Reason, Stack)
    end.
