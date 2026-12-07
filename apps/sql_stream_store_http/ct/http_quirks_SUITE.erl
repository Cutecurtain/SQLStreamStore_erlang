%%%-------------------------------------------------------------------
%% @doc Client gaps the acceptance module does not cover.
%%
%% Not a C# class. Not under `test/`. Does not wrap a percent-id
%% acceptance row. Does not skip one. The slash-id row forces a
%% two-segment prefix. The no-slash row does not start a client.
%% The other rows use the random 1-or-2 fixture.
%% @end
%%%-------------------------------------------------------------------

-module(http_quirks_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    append_stream_percent_id_is_uri_format_exception/1,
    slash_id_round_trips_through_two_segment_prefix/1,
    append_expected_version_minus_4_does_not_connect/1,
    delete_stream_expected_version_minus_3_does_not_connect/1,
    set_metadata_expected_version_minus_4_does_not_connect/1,
    set_metadata_meta_word_does_not_connect/1,
    list_pattern_encodes_slash_and_ampersand/1,
    read_next_on_end_is_empty_and_missing_link_errors/1,
    space_in_append_id_is_badarg_and_get_metadata_reaches_server/1,
    head_position_follows_308_and_is_page_max/1,
    prefetch_false_loads_message_url/1,
    forwards_page_of_three_is_version_ascending/1,
    base_address_without_slash_is_badarg/1,
    dispose_then_append_is_disposed/1,
    redirect_307_is_not_followed/1
]).

suite() ->
    [{timetrap, {seconds, 30}}].

all() ->
    [
        append_stream_percent_id_is_uri_format_exception,
        slash_id_round_trips_through_two_segment_prefix,
        append_expected_version_minus_4_does_not_connect,
        delete_stream_expected_version_minus_3_does_not_connect,
        set_metadata_expected_version_minus_4_does_not_connect,
        set_metadata_meta_word_does_not_connect,
        list_pattern_encodes_slash_and_ampersand,
        read_next_on_end_is_empty_and_missing_link_errors,
        space_in_append_id_is_badarg_and_get_metadata_reaches_server,
        head_position_follows_308_and_is_page_max,
        prefetch_false_loads_message_url,
        forwards_page_of_three_is_version_ascending,
        base_address_without_slash_is_badarg,
        dispose_then_append_is_disposed,
        redirect_307_is_not_followed
    ].

%% Two segments for the slash-id row only. No client for the missing
%% slash. Every other row keeps the random 1-or-2 fixture.
init_per_testcase(slash_id_round_trips_through_two_segment_prefix, Config) ->
    Prefix = sql_stream_store_http_stripper:prefix_segments(2),
    2 = sql_stream_store_http_stripper:segment_count(Prefix),
    {ok, Fixture} = sql_stream_store_http_fixture:start(#{prefix => Prefix}),
    2 = sql_stream_store_http_stripper:segment_count(sql_stream_store_http_fixture:prefix(Fixture)),
    [{fixture, Fixture} | Config];
init_per_testcase(base_address_without_slash_is_badarg, Config) ->
    {ok, Fixture} = sql_stream_store_http_fixture:start(#{client => false}),
    false = maps:is_key(store, Fixture),
    [{fixture, Fixture} | Config];
init_per_testcase(_Case, Config) ->
    {ok, Fixture} = sql_stream_store_http_fixture:start(),
    [{fixture, Fixture} | Config].

%% Client, stripper, listener, store. An already-disposed store, and a
%% fixture that never started a client, must not fail this.
end_per_testcase(_Case, Config) ->
    ok = sql_stream_store_http_fixture:stop(fixture(Config)),
    Config.

%% Do not retry with a different encoding. A successful append means
%% the encoding or the server changed. Stop.
append_stream_percent_id_is_uri_format_exception(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    InMemory = sql_stream_store_http_fixture:in_memory(Fixture),
    {error, {http_status, 500, <<"UriFormatException">>}} =
        sql_stream_store:append_to_stream(
            Store,
            <<"stream%id">>,
            ?EXPECTED_VERSION_NO_STREAM,
            [message(<<"11111111-1111-1111-1111-111111111111">>, <<"{}">>)]
        ),
    {ok, #read_stream_page{status = stream_not_found, messages = []}} =
        sql_stream_store:read_stream_forwards(InMemory, <<"stream%id">>, 0, 10, true),
    [{<<"POST">>, Target}] = sql_stream_store_http_fixture:stripper_log(Fixture),
    {_, _} = binary:match(Target, <<"stream%25id">>),
    nomatch = binary:match(Target, <<"stream%2525id">>).

%% Forced two-segment prefix. A `../` link resolved against the page
%% URI stays under that prefix and still names `stream/id`. Resolving
%% it against `/` drops the prefix and the stripper 404s.
slash_id_round_trips_through_two_segment_prefix(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    InMemory = sql_stream_store_http_fixture:in_memory(Fixture),
    Prefix = sql_stream_store_http_fixture:prefix(Fixture),
    2 = sql_stream_store_http_stripper:segment_count(Prefix),
    Id = <<"22222222-2222-2222-2222-222222222222">>,
    {ok, #append_result{current_version = 0}} = sql_stream_store:append_to_stream(
        Store,
        <<"stream/id">>,
        ?EXPECTED_VERSION_NO_STREAM,
        [message(Id, <<"{\"k\":1}">>)]
    ),
    {ok, #read_stream_page{messages = [ClientRead]}} =
        sql_stream_store:read_stream_forwards(Store, <<"stream/id">>, 0, 1, true),
    <<"stream/id">> = ClientRead#stream_message.stream_id,
    {ok, #read_stream_page{status = success, stream_id = <<"stream/id">>, messages = [Stored]}} =
        sql_stream_store:read_stream_forwards(InMemory, <<"stream/id">>, 0, 10, true),
    <<"stream/id">> = Stored#stream_message.stream_id,
    Id = Stored#stream_message.message_id,
    true = lists:any(
        fun({_Method, Target}) ->
            binary:match(Target, <<"stream%252fid">>) =/= nomatch
        end,
        sql_stream_store_http_fixture:stripper_log(Fixture)
    ),
    Encoded = sql_stream_store_http_encode:encode_stream_id(<<"stream/id">>),
    <<"stream%252fid">> = Encoded,
    Path = <<"streams/", Encoded/binary, "?d=f&p=0&m=1">>,
    {ok, #{status := 200, body := Body, uri := PageUri}} =
        sql_stream_store_http_transport:request(
            sql_stream_store_http_fixture:base_address(Fixture),
            <<"GET">>,
            Path,
            hal_headers(),
            <<>>
        ),
    true = starts_with(Prefix, maps:get(path, PageUri)),
    true = binary:match(maps:get(path, PageUri), <<"/streams/stream%252fid">>) =/= nomatch,
    {Href, <<"stream/id">>} = feed_link(Body),
    {_, _} = binary:match(Href, <<"../">>),
    {_, _} = binary:match(Href, <<"stream%252fid">>),
    Before = length(sql_stream_store_http_fixture:stripper_log(Fixture)),
    {ok, #{status := 200, body := Followed}} =
        sql_stream_store_http_transport:follow(PageUri, Href, hal_headers()),
    [{<<"GET">>, FollowedTarget}] = lists:nthtail(
        Before,
        sql_stream_store_http_fixture:stripper_log(Fixture)
    ),
    true = starts_with(Prefix, FollowedTarget),
    true = binary:match(FollowedTarget, <<"/streams/stream%252fid">>) =/= nomatch,
    nomatch = binary:match(FollowedTarget, <<"/streams/stream/id">>),
    {_, <<"stream/id">>} = feed_link(Followed).

append_expected_version_minus_4_does_not_connect(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    InMemory = sql_stream_store_http_fixture:in_memory(Fixture),
    StreamId = <<"minus-4">>,
    {ok, _} = sql_stream_store:append_to_stream(
        InMemory,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [message(<<"33333333-3333-3333-3333-333333333333">>, <<"{}">>)]
    ),
    Before = stream_snapshot(InMemory, StreamId),
    Count = sql_stream_store_http_fixture:stripper_count(Fixture),
    {error, badarg} = sql_stream_store:append_to_stream(
        Store,
        StreamId,
        -4,
        [message(<<"33333333-3333-3333-3333-333333333334">>, <<"{}">>)]
    ),
    Count = sql_stream_store_http_fixture:stripper_count(Fixture),
    Before = stream_snapshot(InMemory, StreamId).

delete_stream_expected_version_minus_3_does_not_connect(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    InMemory = sql_stream_store_http_fixture:in_memory(Fixture),
    StreamId = <<"minus-3">>,
    {ok, _} = sql_stream_store:append_to_stream(
        InMemory,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [message(<<"44444444-4444-4444-4444-444444444444">>, <<"{}">>)]
    ),
    Before = stream_snapshot(InMemory, StreamId),
    Count = sql_stream_store_http_fixture:stripper_count(Fixture),
    {error, badarg} = sql_stream_store:delete_stream(Store, StreamId, -3),
    Count = sql_stream_store_http_fixture:stripper_count(Fixture),
    Before = stream_snapshot(InMemory, StreamId),
    {ok, #read_stream_page{status = success, messages = [_Kept]}} =
        sql_stream_store:read_stream_forwards(InMemory, StreamId, 0, 10, true).

set_metadata_expected_version_minus_4_does_not_connect(Config) ->
    reject_set(Config, -4, undefined).

set_metadata_meta_word_does_not_connect(Config) ->
    reject_set(Config, ?EXPECTED_VERSION_ANY, <<"meta">>).

%% `p=a/b` is encoded once. `p=a&b` is one key. Anything with max 10
%% and no token is the unreserved string, prefix in front, no `c=`.
list_pattern_encodes_slash_and_ampersand(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    Prefix = sql_stream_store_http_fixture:prefix(Fixture),
    ok = append_id(Store, <<"a/b-one">>, <<"55555555-5555-5555-5555-555555555551">>),
    ok = append_id(Store, <<"a/b-two">>, <<"55555555-5555-5555-5555-555555555552">>),
    ok = append_id(Store, <<"a&b">>, <<"55555555-5555-5555-5555-555555555553">>),
    Before = length(sql_stream_store_http_fixture:stripper_log(Fixture)),
    {ok, #list_streams_page{stream_ids = SlashIds}} =
        sql_stream_store:list_streams(Store, {starts_with, <<"a/b">>}, 10, undefined),
    [SlashTarget] = new_gets(Fixture, Before),
    true = has_either(SlashTarget, <<"p=a%2f">>, <<"p=a%2F">>),
    nomatch = binary:match(SlashTarget, <<"p=a/b">>),
    {_, _} = binary:match(SlashTarget, <<"&t=s&">>),
    [<<"a/b-one">>, <<"a/b-two">>] = SlashIds,
    true = lists:all(fun(Id) -> binary:match(Id, <<"a/b">>) =:= {0, 3} end, SlashIds),
    AmpBefore = length(sql_stream_store_http_fixture:stripper_log(Fixture)),
    {ok, #list_streams_page{stream_ids = [<<"a&b">>]}} =
        sql_stream_store:list_streams(Store, {starts_with, <<"a&b">>}, 10, undefined),
    [AmpTarget] = new_gets(Fixture, AmpBefore),
    {_, _} = binary:match(AmpTarget, <<"p=a%26b">>),
    nomatch = binary:match(AmpTarget, <<"p=a&">>),
    nomatch = binary:match(AmpTarget, <<"&b=">>),
    AnyBefore = length(sql_stream_store_http_fixture:stripper_log(Fixture)),
    {ok, #list_streams_page{}} = sql_stream_store:list_streams(Store, 10, undefined),
    [AnyTarget] = new_gets(Fixture, AnyBefore),
    true = target_rest(Prefix, AnyTarget) =:= <<"/streams?p=&t=&m=10">>,
    nomatch = binary:match(AnyTarget, <<"c=">>).

%% End pages return an empty page. A page that is not the end and has
%% no `next` or `previous` still errors. HAL emits the link when
%% `is_end` is false, so that branch is the function `read_next` calls.
read_next_on_end_is_empty_and_missing_link_errors(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    {store, sql_stream_store_http_store, Pid} = Store,
    ok = append_id(Store, <<"end-page">>, <<"66666666-6666-6666-6666-666666666666">>),
    {ok, All = #read_all_page{is_end = true, direction = forward}} =
        sql_stream_store:read_all_forwards(Store, 0, 10, true),
    AllCount = sql_stream_store_http_fixture:stripper_count(Fixture),
    {ok, #read_all_page{
        messages = [],
        is_end = true,
        direction = forward,
        from_position = AllFrom,
        next_position = AllNext
    }} = sql_stream_store:read_next(All),
    AllFrom = All#read_all_page.from_position,
    AllNext = All#read_all_page.next_position,
    AllCount = sql_stream_store_http_fixture:stripper_count(Fixture),
    {ok, Back = #read_stream_page{is_end = true, direction = backward}} =
        sql_stream_store:read_stream_backwards(Store, <<"end-page">>, ?STREAM_VERSION_END, 10, true),
    BackCount = sql_stream_store_http_fixture:stripper_count(Fixture),
    Last = Back#read_stream_page.last_stream_version,
    {ok, #read_stream_page{
        messages = [],
        is_end = true,
        direction = backward,
        from_stream_version = Last,
        last_stream_version = Last,
        next_stream_version = BackNext,
        last_stream_position = BackPos
    }} = sql_stream_store:read_next(Back),
    BackNext = Back#read_stream_page.next_stream_version,
    BackPos = Back#read_stream_page.last_stream_position,
    BackCount = sql_stream_store_http_fixture:stripper_count(Fixture),
    missing_link(fun sql_stream_store_http_store:stream_read_next/5, Pid, forward),
    missing_link(fun sql_stream_store_http_store:stream_read_next/5, Pid, backward),
    missing_link(fun sql_stream_store_http_store:all_read_next/5, Pid, forward),
    missing_link(fun sql_stream_store_http_store:all_read_next/5, Pid, backward),
    BackCount = sql_stream_store_http_fixture:stripper_count(Fixture).

space_in_append_id_is_badarg_and_get_metadata_reaches_server(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    Count = sql_stream_store_http_fixture:stripper_count(Fixture),
    {error, badarg} = sql_stream_store:append_to_stream(
        Store,
        <<" ">>,
        ?EXPECTED_VERSION_NO_STREAM,
        [message(<<"77777777-7777-7777-7777-777777777771">>, <<"{}">>)]
    ),
    {error, badarg} = sql_stream_store:append_to_stream(
        Store,
        <<"a b">>,
        ?EXPECTED_VERSION_NO_STREAM,
        [message(<<"77777777-7777-7777-7777-777777777772">>, <<"{}">>)]
    ),
    Count = sql_stream_store_http_fixture:stripper_count(Fixture),
    {ok, #stream_metadata{
        stream_id = <<"a b">>,
        metadata_stream_version = -1
    }} = sql_stream_store:get_stream_metadata(Store, <<"a b">>),
    true = sql_stream_store_http_fixture:stripper_count(Fixture) > Count,
    true = lists:any(
        fun({_Method, Target}) ->
            binary:match(Target, <<"a%20b">>) =/= nomatch
        end,
        sql_stream_store_http_fixture:stripper_log(Fixture)
    ).

%% Empty store is `-1` after the 308. One append makes the page max
%% `0`. Do not fill the head from the in-memory store.
head_position_follows_308_and_is_page_max(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    Prefix = sql_stream_store_http_fixture:prefix(Fixture),
    {ok, -1} = sql_stream_store:read_head_position(Store),
    [{<<"HEAD">>, First}, {<<"HEAD">>, Second}] =
        sql_stream_store_http_fixture:stripper_log(Fixture),
    <<"/stream">> = target_rest(Prefix, First),
    <<"/stream?d=b&p=-1&m=20">> = target_rest(Prefix, Second),
    ok = append_id(Store, <<"head">>, <<"88888888-8888-8888-8888-888888888888">>),
    {ok, 0} = sql_stream_store:read_head_position(Store),
    Heads = [
        Target
     || {<<"HEAD">>, Target} <- sql_stream_store_http_fixture:stripper_log(Fixture)
    ],
    [First, Second, Third, Fourth] = Heads,
    <<"/stream">> = target_rest(Prefix, Third),
    <<"/stream?d=b&p=-1&m=20">> = target_rest(Prefix, Fourth).

prefetch_false_loads_message_url(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    ok = append_id(Store, <<"one">>, <<"99999999-9999-9999-9999-999999999999">>, <<"{\"n\":1}">>),
    {ok, #read_stream_page{messages = [Message]}} =
        sql_stream_store:read_stream_forwards(Store, <<"one">>, 0, 1, false),
    false = is_binary(Message#stream_message.json_data),
    PageQuery = <<"d=f&p=0&m=1">>,
    [Page] = [
        Target
     || {<<"GET">>, Target} <- sql_stream_store_http_fixture:stripper_log(Fixture),
        binary:match(Target, PageQuery) =/= nomatch
    ],
    {_, _} = binary:match(Page, <<"/streams/one?">>),
    Before = length(sql_stream_store_http_fixture:stripper_log(Fixture)),
    {ok, Text} = sql_stream_store:get_json_data(Message),
    true = is_binary(Text),
    #{<<"n">> := 1} = json:decode(Text),
    {ok, Text} = sql_stream_store:get_json_data(Message),
    SelfGets = lists:nthtail(Before, sql_stream_store_http_fixture:stripper_log(Fixture)),
    [{<<"GET">>, FirstSelf}, {<<"GET">>, SecondSelf}] = SelfGets,
    true = is_message_url(FirstSelf),
    true = is_message_url(SecondSelf),
    nomatch = binary:match(FirstSelf, PageQuery),
    nomatch = binary:match(SecondSelf, PageQuery),
    false = FirstSelf =:= Page,
    false = SecondSelf =:= Page.

%% Wire order is descending. The record order after the reverse is
%% stream version ascending. Do not assert the wire.
forwards_page_of_three_is_version_ascending(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    {ok, #append_result{current_version = 2}} = sql_stream_store:append_to_stream(
        Store,
        <<"three">>,
        ?EXPECTED_VERSION_NO_STREAM,
        [
            message(<<"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa1">>, <<"{\"n\":0}">>),
            message(<<"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa2">>, <<"{\"n\":1}">>),
            message(<<"aaaaaaaa-aaaa-aaaa-aaaa-aaaaaaaaaaa3">>, <<"{\"n\":2}">>)
        ]
    ),
    {ok, #read_stream_page{messages = Messages}} =
        sql_stream_store:read_stream_forwards(Store, <<"three">>, 0, 3, true),
    [0, 1, 2] = [Message#stream_message.stream_version || Message <- Messages].

base_address_without_slash_is_badarg(Config) ->
    Fixture = fixture(Config),
    Port = sql_stream_store_http_stripper:port(maps:get(stripper, Fixture)),
    Base = <<"http://127.0.0.1:", (integer_to_binary(Port))/binary>>,
    false = binary:last(Base) =:= $/,
    0 = sql_stream_store_http_fixture:stripper_count(Fixture),
    {error, badarg} = sql_stream_store_http_store:start_link(#{base_address => Base}),
    0 = sql_stream_store_http_fixture:stripper_count(Fixture).

dispose_then_append_is_disposed(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    Count = sql_stream_store_http_fixture:stripper_count(Fixture),
    ok = sql_stream_store:dispose(Store),
    {error, disposed} = sql_stream_store:append_to_stream(
        Store,
        <<"after-dispose">>,
        ?EXPECTED_VERSION_NO_STREAM,
        [message(<<"bbbbbbbb-bbbb-bbbb-bbbb-bbbbbbbbbbb1">>, <<"{}">>)]
    ),
    Count = sql_stream_store_http_fixture:stripper_count(Fixture).

%% Through the transport, follow left on. The store does not request
%% version `-1`. A second stripper entry is the follower, and a failure.
redirect_307_is_not_followed(Config) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    Prefix = sql_stream_store_http_fixture:prefix(Fixture),
    ok = append_id(Store, <<"id">>, <<"cccccccc-cccc-cccc-cccc-ccccccccccc1">>),
    Before = length(sql_stream_store_http_fixture:stripper_log(Fixture)),
    {ok, #{status := 307, headers := Headers}} =
        sql_stream_store_http_transport:request(
            sql_stream_store_http_fixture:base_address(Fixture),
            <<"GET">>,
            <<"streams/id/-1">>,
            hal_headers(),
            <<>>
        ),
    <<"0">> = header(<<"location">>, Headers),
    nomatch = binary:match(header(<<"location">>, Headers), <<"/">>),
    [{<<"GET">>, Target}] = lists:nthtail(
        Before,
        sql_stream_store_http_fixture:stripper_log(Fixture)
    ),
    <<"/streams/id/-1">> = target_rest(Prefix, Target),
    nomatch = binary:match(Target, <<"/streams/id/0">>).

reject_set(Config, Expected, Meta) ->
    Fixture = fixture(Config),
    Store = sql_stream_store_http_fixture:store(Fixture),
    InMemory = sql_stream_store_http_fixture:in_memory(Fixture),
    StreamId = <<"meta-reject">>,
    {ok, _} = sql_stream_store:append_to_stream(
        InMemory,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [message(<<"dddddddd-dddd-dddd-dddd-ddddddddddd1">>, <<"{}">>)]
    ),
    {StreamId, -1} = metadata_version(InMemory, StreamId),
    Count = sql_stream_store_http_fixture:stripper_count(Fixture),
    {error, badarg} = sql_stream_store:set_stream_metadata(
        Store,
        StreamId,
        Expected,
        undefined,
        undefined,
        Meta
    ),
    Count = sql_stream_store_http_fixture:stripper_count(Fixture),
    {StreamId, -1} = metadata_version(InMemory, StreamId),
    false = lists:any(
        fun({Method, _Target}) -> Method =:= <<"POST">> end,
        sql_stream_store_http_fixture:stripper_log(Fixture)
    ).

missing_link(Fun, Pid, Direction) ->
    {error, failed_to_resolve_relationship} = Fun(
        Pid,
        #{},
        #{},
        false,
        #{direction => Direction, is_end => false}
    ).

append_id(Store, StreamId, MessageId) ->
    append_id(Store, StreamId, MessageId, <<"{}">>).

append_id(Store, StreamId, MessageId, Json) ->
    {ok, #append_result{}} = sql_stream_store:append_to_stream(
        Store,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        [message(MessageId, Json)]
    ),
    ok.

stream_snapshot(Store, StreamId) ->
    {ok, #read_stream_page{
        status = Status,
        messages = Messages
    }} = sql_stream_store:read_stream_forwards(Store, StreamId, 0, 10, true),
    {Status, [
        {Message#stream_message.message_id, Message#stream_message.stream_version}
     || Message <- Messages
    ]}.

metadata_version(Store, StreamId) ->
    {ok, #stream_metadata{
        stream_id = Id,
        metadata_stream_version = Version
    }} = sql_stream_store:get_stream_metadata(Store, StreamId),
    {Id, Version}.

feed_link(Body) ->
    Doc = json:decode(Body),
    Link = maps:get(<<"streamStore:feed">>, maps:get(<<"_links">>, Doc)),
    {maps:get(<<"href">>, Link), maps:get(<<"title">>, Link)}.

new_gets(Fixture, Before) ->
    [
        Target
     || {<<"GET">>, Target} <- lists:nthtail(
            Before,
            sql_stream_store_http_fixture:stripper_log(Fixture)
        )
    ].

has_either(Target, Left, Right) ->
    binary:match(Target, Left) =/= nomatch orelse binary:match(Target, Right) =/= nomatch.

starts_with(Prefix, Target) ->
    Size = byte_size(Prefix),
    case Target of
        <<Prefix:Size/binary, _/binary>> ->
            true;
        _ ->
            false
    end.

%% The prefix is in front. The remainder is the path HAL sees, with
%% its leading slash. A resolution against `/` has no prefix to strip.
target_rest(Prefix, Target) ->
    Size = byte_size(Prefix),
    case Target of
        <<Prefix:Size/binary, Rest/binary>> ->
            Rest;
        _ ->
            error({prefix_missing, Prefix, Target})
    end.

is_message_url(Target) ->
    binary:match(Target, <<"/streams/one/0">>) =/= nomatch andalso
        binary:match(Target, <<"?">>) =:= nomatch.

hal_headers() ->
    [{<<"Accept">>, <<"application/hal+json">>}].

header(Name, Headers) ->
    Name1 = string:lowercase(Name),
    case [Value || {Key, Value} <- Headers, string:lowercase(Key) =:= Name1] of
        [Value] ->
            Value;
        [] ->
            error({missing_header, Name, Headers})
    end.

message(Id, JsonData) ->
    #new_stream_message{
        message_id = Id,
        type = <<"type">>,
        json_data = JsonData,
        json_metadata = undefined
    }.

fixture(Config) ->
    proplists:get_value(fixture, Config).
