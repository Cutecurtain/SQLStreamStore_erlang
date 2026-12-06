%%%-------------------------------------------------------------------
%% @doc Wire details the ported subset assertions do not check.
%%
%% Not a C# class. One case per plan bullet. Does not follow unless
%% that case is the followed half of a 308. One new in-memory store
%% and one listener on port 0 per testcase. Does not use the root
%% hook and does not set `store_factory`.
%%
%% `created_utc` starts the store with a fixed clock. `canonical_urls_disabled`
%% starts the listener with `use_canonical_urls` false. The default
%% stays true. The `D=f` case uses that default.
%% @end
%%%-------------------------------------------------------------------

-module(hal_quirks_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([
    append_conflict_body/1,
    expected_version_above_int32/1,
    expected_version_below_minimum/1,
    all_stream_forwards_negative_position/1,
    all_stream_message_missing_position/1,
    message_by_id_is_empty/1,
    docs_accept_preference/1,
    append_field_failures/1,
    stream_id_double_unescape/1,
    embedded_messages_descending/1,
    created_utc/1,
    all_stream_curies/1,
    all_stream_find/1,
    canonical_urls_disabled/1,
    uppercase_direction_query/1
]).

-define(NIL_GUID, <<"00000000-0000-0000-0000-000000000000">>).
-define(EXPECTED_DETAIL, <<"Expected header 'SSS-ExpectedVersion' to have an expected version => -3.">>).

suite() ->
    [{timetrap, {seconds, 120}}].

all() ->
    [
        append_conflict_body,
        expected_version_above_int32,
        expected_version_below_minimum,
        all_stream_forwards_negative_position,
        all_stream_message_missing_position,
        message_by_id_is_empty,
        docs_accept_preference,
        append_field_failures,
        stream_id_double_unescape,
        embedded_messages_descending,
        created_utc,
        all_stream_curies,
        all_stream_find,
        canonical_urls_disabled,
        uppercase_direction_query
    ].

init_per_testcase(created_utc, Config) ->
    start_listener(Config, clock(), #{});
init_per_testcase(canonical_urls_disabled, Config) ->
    start_listener(Config, fun() -> erlang:system_time(microsecond) end, #{
        use_canonical_urls => false
    });
init_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:init(Config).

end_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:finish(Config).

%% 409 body. No charset on `application/hal+json`. No trailing period.
append_conflict_body(Config) ->
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, <<"a-stream">>, 1),
    {ok, 409, Headers, Body} = post(Config, <<"/streams/a-stream">>, [
        {<<"SSS-ExpectedVersion">>, <<"5">>},
        {<<"content-type">>, <<"text/plain">>}
    ], message_body(new_guid())),
    <<"application/hal+json">> = header(<<"content-type">>, Headers),
    nomatch = binary:match(header(<<"content-type">>, Headers), <<"charset">>),
    #{
        <<"type">> := <<"WrongExpectedVersionException">>,
        <<"title">> := <<"Wrong expected version.">>,
        <<"detail">> := Detail
    } = json:decode(Body),
    %% A period sits inside `WrongExpectedVersion.Stream`. The sentence
    %% itself has no trailing period.
    <<"Append failed due to WrongExpectedVersion.Stream: a-stream, Expected version: 5">> = Detail,
    true = binary:last(Detail) =/= $.,
    false = has_header(<<"transfer-encoding">>, Headers),
    Length = integer_to_binary(byte_size(Body)),
    Length = header(<<"content-length">>, Headers),
    assert_relative(Config, Headers, Body).

%% Above int32 max. The header does not parse. It is any, so a new
%% stream is 200, not 400 and not 409.
expected_version_above_int32(Config) ->
    {ok, 200, Headers, Body} = post(Config, <<"/streams/overflow">>, [
        {<<"SSS-ExpectedVersion">>, <<"2147483648">>}
    ], message_body(new_guid())),
    true = 200 =/= 400,
    false = has_header(<<"location">>, Headers),
    0 = maps:get(<<"currentVersion">>, json:decode(Body)),
    {ok, #read_stream_page{messages = [_]}} =
        sql_stream_store:read_stream_forwards(store(Config), <<"overflow">>, 0, 20, false).

%% Metadata and append reject `< -3` in HAL and do not write. Delete
%% does not. The HTTP status is the store's result, not the append 400.
expected_version_below_minimum(Config) ->
    {ok, 400, MetaHeaders, MetaBody} = post(Config, <<"/streams/meta-minus-four/metadata">>, [
        {<<"SSS-ExpectedVersion">>, <<"-4">>}
    ], <<"{\"maxCount\":1}">>),
    assert_expected_header(MetaHeaders, MetaBody),
    {ok, #stream_metadata{metadata_stream_version = -1, max_count = undefined}} =
        sql_stream_store:get_stream_metadata(store(Config), <<"meta-minus-four">>),
    {ok, 400, AppendHeaders, AppendBody} = post(Config, <<"/streams/append-minus-four">>, [
        {<<"SSS-ExpectedVersion">>, <<"-4">>}
    ], message_body(new_guid())),
    assert_expected_header(AppendHeaders, AppendBody),
    {ok, #read_stream_page{status = stream_not_found, messages = []}} =
        sql_stream_store:read_stream_forwards(store(Config), <<"append-minus-four">>, 0, 20, false),
    MissingStore = sql_stream_store:delete_stream(store(Config), <<"missing-store">>, -4),
    {ok, MissingHttp, _, _} = delete(Config, <<"/streams/missing-http">>, <<"-4">>),
    MissingHttp = delete_status(MissingStore),
    true = MissingHttp =/= 400,
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, <<"via-store">>, 1),
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, <<"via-http">>, 1),
    ExistingStore = sql_stream_store:delete_stream(store(Config), <<"via-store">>, -4),
    {ok, ExistingHttp, _, _} = delete(Config, <<"/streams/via-http">>, <<"-4">>),
    ExistingHttp = delete_status(ExistingStore),
    true = ExistingHttp =/= 400.

%% Forwards `p < 0` clamps to 0, then the canonical check runs.
%% The non-following client sees the 308. The followed request is 200.
all_stream_forwards_negative_position(Config) ->
    {ok, 308, Headers, <<>>} = request(Config, <<"GET">>, <<"/stream?d=f&p=-1&m=20">>),
    <<"stream?d=f&p=0&m=20">> = header(<<"location">>, Headers),
    <<"0">> = header(<<"content-length">>, Headers),
    assert_relative(Config, Headers, header(<<"location">>, Headers)),
    {ok, 200, FollowHeaders, FollowBody} = request(
        Config,
        <<"GET">>,
        header(<<"location">>, Headers)
    ),
    true = 200 =/= 500,
    0 = maps:get(<<"fromPosition">>, json:decode(FollowBody)),
    assert_relative(Config, FollowHeaders, FollowBody),
    {ok, 200, _, _, _} = sql_stream_store_hal_fixture:follow(
        Config,
        <<"GET">>,
        <<"/stream?d=f&p=-1&m=20">>
    ).

%% A miss uses the requested position. Not `stream/0`. Not `@0`.
all_stream_message_missing_position(Config) ->
    {ok, 404, Headers, Body} = request(Config, <<"GET">>, <<"/stream/5">>),
    Doc = json:decode(Body),
    Message = maps:get(<<"streamStore:message">>, maps:get(<<"_links">>, Doc)),
    <<"../stream/5">> = maps:get(<<"href">>, Message),
    <<"@5">> = maps:get(<<"title">>, Message),
    nomatch = binary:match(Body, <<"stream/0">>),
    nomatch = binary:match(Body, <<"@0">>),
    false = has_header(<<"etag">>, Headers),
    assert_relative(Config, Headers, Body).

%% No read-by-id. GET is 404 empty. DELETE of a missing message is 204.
message_by_id_is_empty(Config) ->
    Path = <<"/streams/a-stream/", ?NIL_GUID/binary>>,
    {ok, 404, GetHeaders, <<>>} = request(Config, <<"GET">>, Path),
    false = has_header(<<"content-type">>, GetHeaders),
    <<"0">> = header(<<"content-length">>, GetHeaders),
    false = has_header(<<"etag">>, GetHeaders),
    {ok, 204, DeleteHeaders, <<>>} = sql_stream_store_hal_client:request(
        port(Config),
        <<"DELETE">>,
        Path,
        [],
        <<>>
    ),
    <<"0">> = header(<<"content-length">>, DeleteHeaders),
    false = has_header(<<"transfer-encoding">>, DeleteHeaders).

%% The test assigns Accept, which replaces the default. Do not append
%% `application/hal+json`. Markdown wins the combined header. JSON is
%% selected only when it is the request.
docs_accept_preference(Config) ->
    Markdown = read_schema(<<"append.schema.md">>),
    Json = read_schema(<<"append.schema.json">>),
    {ok, 200, MdHeaders, MdBody} = request(Config, <<"GET">>, <<"/docs/append">>, [
        {<<"accept">>, <<"text/markdown, application/schema+json">>}
    ]),
    Markdown = MdBody,
    <<"text/markdown; charset=utf-8">> = header(<<"content-type">>, MdHeaders),
    {ok, 200, JsonHeaders, JsonBody} = request(Config, <<"GET">>, <<"/docs/append">>, [
        {<<"accept">>, <<"application/schema+json">>}
    ]),
    Json = JsonBody,
    <<"application/schema+json">> = header(<<"content-type">>, JsonHeaders),
    nomatch = binary:match(header(<<"content-type">>, JsonHeaders), <<"charset">>),
    nomatch = binary:match(header(<<"content-type">>, JsonHeaders), <<"hal+json">>).

%% `{}` stays the ported 400. A missing `jsonData` is 400, not 500.
%% `type` `""` is 400, not a store error.
append_field_failures(Config) ->
    {ok, 400, _, Empty} = post(Config, <<"/streams/fields">>, [], <<"{}">>),
    #{
        <<"type">> := <<"InvalidAppendRequestException">>,
        <<"title">> := <<"Bad format.">>,
        <<"detail">> := <<"'messageId' at index 0 was improperly formatted.">>
    } = json:decode(Empty),
    Id = new_guid(),
    Missing = iolist_to_binary([
        <<"{\"messageId\":\"">>,
        Id,
        <<"\",\"type\":\"type\"}">>
    ]),
    {ok, 400, _, MissingBody} = post(Config, <<"/streams/fields">>, [], Missing),
    #{
        <<"type">> := <<"InvalidAppendRequestException">>,
        <<"detail">> := <<"'jsonData' at index 0 was not set.">>
    } = json:decode(MissingBody),
    EmptyType = iolist_to_binary([
        <<"{\"messageId\":\"">>,
        Id,
        <<"\",\"type\":\"\",\"jsonData\":{}}">>
    ]),
    {ok, 400, _, TypeBody} = post(Config, <<"/streams/fields">>, [], EmptyType),
    #{
        <<"type">> := <<"InvalidAppendRequestException">>,
        <<"detail">> := <<"'type' at index 0 was empty.">>
    } = json:decode(TypeBody).

%% `%252f` round-trips to `/`. `100%20off` does not. The second
%% unescape turns it into `100 off`. Do not fix that. A `%` that is
%% not two hex digits after that unescape is 500. The request encodes
%% the percent as `%25` so the router's first decode does not 400.
stream_id_double_unescape(Config) ->
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, <<"a/b">>, 1),
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, <<"100%20off">>, 1),
    {ok, 200, Headers, Body} = request(
        Config,
        <<"GET">>,
        <<"/streams/a%252fb?d=b&p=-1&m=20">>
    ),
    Doc = json:decode(Body),
    Feed = maps:get(<<"streamStore:feed">>, maps:get(<<"_links">>, Doc)),
    <<"a/b">> = maps:get(<<"title">>, Feed),
    <<"../streams/a%252fb?d=b&p=-1&m=20">> = maps:get(<<"href">>, Feed),
    nomatch = binary:match(maps:get(<<"href">>, Feed), <<"streams/a/b">>),
    assert_relative(Config, Headers, Body),
    {ok, 200, _, AllBody} = request(Config, <<"GET">>, <<"/stream?d=b&p=-1&m=20">>),
    All = json:decode(AllBody),
    Percent = message_by_stream(All, <<"100%20off">>),
    nomatch = binary:match(
        maps:get(<<"href">>, maps:get(<<"streamStore:message">>, maps:get(<<"_links">>, Percent))),
        <<"streams/100%20off">>
    ),
    {Start, _} = binary:match(
        maps:get(<<"href">>, maps:get(<<"streamStore:message">>, maps:get(<<"_links">>, Percent))),
        <<"streams/100%2520off/">>
    ),
    true = is_integer(Start),
    {ok, 404, CorruptHeaders, CorruptBody} = request(
        Config,
        <<"GET">>,
        <<"/streams/100%2520off?d=b&p=-1&m=20">>
    ),
    Corrupt = json:decode(CorruptBody),
    CorruptFeed = maps:get(<<"streamStore:feed">>, maps:get(<<"_links">>, Corrupt)),
    <<"100 off">> = maps:get(<<"title">>, CorruptFeed),
    true = maps:get(<<"title">>, CorruptFeed) =/= <<"100%20off">>,
    assert_relative(Config, CorruptHeaders, CorruptBody),
    {ok, 500, BadHeaders, BadBody} = request(Config, <<"GET">>, <<"/streams/bad%25">>),
    #{
        <<"type">> := <<"UriFormatException">>,
        <<"title">> := <<"Internal Server Error">>
    } = json:decode(BadBody),
    <<"application/hal+json">> = header(<<"content-type">>, BadHeaders),
    assert_relative(Config, BadHeaders, BadBody).

%% Store order on the wire would be ascending. Forwards is descending.
embedded_messages_descending(Config) ->
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, <<"three">>, 3),
    {ok, 200, Headers, Body} = request(Config, <<"GET">>, <<"/streams/three?d=f&p=0&m=3">>),
    assert_relative(Config, Headers, Body),
    Doc = json:decode(Body),
    [2, 1, 0] = [maps:get(<<"position">>, Message) || Message <- embedded_messages(Doc)].

%% Fixed clock. Six digits, trailing zeros trimmed, no decimal point
%% when the fraction is 0. `Z`, not `+00:00`, not a bare integer.
created_utc(Config) ->
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, <<"clock">>, 3),
    {ok, 200, Headers, Body} = request(Config, <<"GET">>, <<"/streams/clock?d=f&p=0&m=20">>),
    assert_relative(Config, Headers, Body),
    ByPosition = maps:from_list([
        {maps:get(<<"position">>, Message), maps:get(<<"createdUtc">>, Message)}
     || Message <- embedded_messages(json:decode(Body))
    ]),
    <<"2021-01-01T00:00:00Z">> = maps:get(0, ByPosition),
    <<"2021-01-01T00:00:00.12345Z">> = maps:get(1, ByPosition),
    <<"2021-01-01T00:00:00.123456Z">> = maps:get(2, ByPosition),
    lists:foreach(
        fun(Value) ->
            true = is_binary(Value),
            nomatch = binary:match(Value, <<"+00:00">>),
            true = binary:last(Value) =:= $Z
        end,
        maps:values(ByPosition)
    ).

%% Canonical all-stream URL, so this is 200, not 308. Prefix is `""`.
all_stream_curies(Config) ->
    {ok, 200, Headers, Body} = request(Config, <<"GET">>, <<"/stream?d=b&p=-1&m=20">>),
    assert_relative(Config, Headers, Body),
    Curies = maps:get(<<"curies">>, maps:get(<<"_links">>, json:decode(Body))),
    <<"docs/{rel}">> = maps:get(<<"href">>, Curies),
    true = maps:get(<<"templated">>, Curies),
    <<"text/markdown">> = maps:get(<<"type">>, Curies),
    <<"streamStore">> = maps:get(<<"name">>, Curies),
    <<"en">> = maps:get(<<"hreflang">>, Curies).

all_stream_find(Config) ->
    {ok, 200, Headers, Body} = request(Config, <<"GET">>, <<"/stream?d=b&p=-1&m=20">>),
    assert_relative(Config, Headers, Body),
    Find = maps:get(<<"streamStore:find">>, maps:get(<<"_links">>, json:decode(Body))),
    true = maps:get(<<"templated">>, Find),
    <<"streams/{streamId}">> = maps:get(<<"href">>, Find),
    <<"Find a Stream">> = maps:get(<<"title">>, Find).

%% The default stays true. This listener is the one started with the
%% option false. Self is still the canonical query.
canonical_urls_disabled(Config) ->
    {ok, _} = sql_stream_store_hal_fixture:write_n(Config, <<"a-stream">>, 1),
    {ok, 200, Headers, Body} = request(Config, <<"GET">>, <<"/streams/a-stream">>),
    false = has_header(<<"location">>, Headers),
    true = 200 =/= 308,
    Doc = json:decode(Body),
    <<"../streams/a-stream?d=b&p=-1&m=20">> =
        maps:get(<<"href">>, maps:get(<<"self">>, maps:get(<<"_links">>, Doc))),
    assert_relative(Config, Headers, Body).

%% Canonical compare is case-sensitive. The raw query is not rewritten
%% before the compare. This row is not in the C# theory.
uppercase_direction_query(Config) ->
    {ok, 308, Headers, <<>>} = request(Config, <<"GET">>, <<"/stream?D=f&p=0&m=20">>),
    <<"stream?d=f&p=0&m=20">> = header(<<"location">>, Headers),
    nomatch = binary:match(header(<<"location">>, Headers), <<"D=f">>),
    <<"0">> = header(<<"content-length">>, Headers),
    assert_relative(Config, Headers, header(<<"location">>, Headers)).

assert_expected_header(Headers, Body) ->
    <<"application/hal+json">> = header(<<"content-type">>, Headers),
    #{
        <<"type">> := <<"WrongExpectedVersionException">>,
        <<"title">> := <<"Wrong expected version.">>,
        <<"detail">> := ?EXPECTED_DETAIL
    } = json:decode(Body).

delete_status(ok) ->
    204;
delete_status({error, wrong_expected_version}) ->
    409;
delete_status(Other) ->
    error({unexpected_store_delete, Other}).

message_body(Id) ->
    iolist_to_binary([
        <<"{\"messageId\":\"">>,
        Id,
        <<"\",\"type\":\"type\",\"jsonData\":{}}">>
    ]).

embedded_messages(Doc) ->
    maps:get(<<"streamStore:message">>, maps:get(<<"_embedded">>, Doc)).

message_by_stream(Doc, StreamId) ->
    case [
        Message
     || Message <- embedded_messages(Doc), maps:get(<<"streamId">>, Message) =:= StreamId
    ] of
        [Message] ->
            Message;
        [] ->
            error({missing_message, StreamId})
    end.

read_schema(Name) ->
    Path = filename:join([code:priv_dir(sql_stream_store_hal), "schema", binary_to_list(Name)]),
    {ok, Bin} = file:read_file(Path),
    Bin.

%% The store reads the clock once for the root message before any
%% append. Calls 2, 3, and 4 are the three user messages: no fraction,
%% a trimmed fraction, then six digits. The seventh 100-nanosecond
%% place is not emitted.
clock() ->
    Ref = atomics:new(1, [{signed, false}]),
    fun() ->
        clock_time(atomics:add_get(Ref, 1, 1))
    end.

clock_time(1) ->
    1609459200000000;
clock_time(2) ->
    1609459200000000;
clock_time(3) ->
    1609459200123450;
clock_time(4) ->
    1609459200123456;
clock_time(N) when is_integer(N), N > 4 ->
    1609459200123456.

start_listener(Config, GetUtcNow, Options) ->
    {ok, Pid} = sql_stream_store_in_memory_store:start(#{get_utc_now => GetUtcNow}),
    Store = sql_stream_store:store(sql_stream_store_in_memory_store, Pid),
    {ok, Listener} = sql_stream_store_hal:start_link(Store, Options),
    Port = sql_stream_store_hal:port(Listener),
    [{store, Store}, {listener, Listener}, {port, Port} | Config].

store(Config) ->
    sql_stream_store_hal_fixture:store(Config).

port(Config) ->
    sql_stream_store_hal_fixture:port(Config).

new_guid() ->
    sql_stream_store_hal_fixture:new_guid().

request(Config, Method, Path) ->
    request(Config, Method, Path, []).

request(Config, Method, Path, Headers) ->
    sql_stream_store_hal_fixture:request(Config, Method, Path, Headers).

post(Config, Path, Headers, Body) ->
    sql_stream_store_hal_client:request(port(Config), <<"POST">>, Path, Headers, Body).

delete(Config, Path, Expected) ->
    sql_stream_store_hal_client:request(port(Config), <<"DELETE">>, Path, [
        {<<"SSS-ExpectedVersion">>, Expected}
    ], <<>>).

header(Name, Headers) ->
    sql_stream_store_hal_fixture:header(Name, Headers).

has_header(Name, Headers) ->
    sql_stream_store_hal_fixture:has_header(Name, Headers).

assert_relative(Config, Headers, Body) ->
    PortBin = integer_to_binary(port(Config)),
    assert_no_absolute(PortBin, Body),
    case has_header(<<"location">>, Headers) of
        true ->
            assert_no_absolute(PortBin, header(<<"location">>, Headers));
        false ->
            ok
    end.

%% Schema documents embed `http://json-schema.org`. That is not a
%% link and it does not contain the listener port. Links and
%% `Location` must stay relative.
assert_no_absolute(Port, Bin) ->
    nomatch = binary:match(Bin, <<"127.0.0.1">>),
    nomatch = binary:match(Bin, <<":", Port/binary>>),
    lists:foreach(
        fun(Href) ->
            nomatch = binary:match(Href, <<"://">>),
            nomatch = binary:match(Href, Port),
            nomatch = binary:match(Href, <<"127.0.0.1">>)
        end,
        hrefs(Bin)
    ).

hrefs(Bin) ->
    try json:decode(Bin) of
        Doc when is_map(Doc) ->
            collect_hrefs(Doc);
        _ ->
            []
    catch
        _:_ ->
            []
    end.

collect_hrefs(Map) when is_map(Map) ->
    Own = case maps:find(<<"href">>, Map) of
        {ok, Href} when is_binary(Href) ->
            [Href];
        _ ->
            []
    end,
    Own ++ lists:flatmap(fun collect_hrefs/1, maps:values(Map));
collect_hrefs(List) when is_list(List) ->
    lists:flatmap(fun collect_hrefs/1, List);
collect_hrefs(_) ->
    [].
