%%%-------------------------------------------------------------------
%% @doc Port of `ConditionalRequestTests`.
%%
%% Follows redirects. `If-None-Match` is copied onto the followed
%% request. The metadata row calls `set_stream_metadata` on the store,
%% then GET `/streams/{id}/metadata`. The ETag is the metadata stream
%% version from that call, not a stand-in.
%% @end
%%%-------------------------------------------------------------------

-module(conditional_request_SUITE).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([when_match/1]).

suite() ->
    [{timetrap, {seconds, 60}}].

all() ->
    [when_match].

init_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:init(Config).

end_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:finish(Config).

when_match(_Config) ->
    StreamId = <<"stream-1">>,
    lists:foreach(
        fun({Path, Prepare}) ->
            row(Path, fun() -> when_match_row(Path, Prepare) end)
        end,
        [
            {<<"/stream">>, fun(Store) -> append_one(Store, StreamId) end},
            {<<"/streams/", StreamId/binary>>, fun(Store) -> append_one(Store, StreamId) end},
            {<<"/streams/", StreamId/binary, "/metadata">>, fun(Store) -> set_metadata(Store, StreamId) end}
        ]
    ).

when_match_row(Path, Prepare) ->
    with_fixture(fun(Config) ->
        Store = sql_stream_store_hal_fixture:store(Config),
        ok = Prepare(Store),
        {ok, _Status, Headers, _Body, _Final} = sql_stream_store_hal_fixture:follow(Config, <<"GET">>, Path),
        ETag = sql_stream_store_hal_fixture:header(<<"etag">>, Headers),
        true = is_binary(ETag),
        true = ETag =/= <<>>,
        {ok, 304, _CondHeaders, Body, _CondFinal} = sql_stream_store_hal_fixture:follow(
            Config,
            <<"GET">>,
            Path,
            [{<<"if-none-match">>, ETag}]
        ),
        <<>> = Body
    end).

append_one(Store, StreamId) ->
    Message = #new_stream_message{
        message_id = sql_stream_store_hal_fixture:new_guid(),
        type = <<"type">>,
        json_data = <<"{}">>,
        json_metadata = <<"{}">>
    },
    {ok, _} = sql_stream_store:append_to_stream(Store, StreamId, ?EXPECTED_VERSION_NO_STREAM, [Message]),
    ok.

set_metadata(Store, StreamId) ->
    {ok, _} = sql_stream_store:set_stream_metadata(
        Store,
        StreamId,
        ?EXPECTED_VERSION_NO_STREAM,
        1,
        undefined,
        undefined
    ),
    ok.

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
