%%%-------------------------------------------------------------------
%% @doc List-streams acceptance cases. One function per live C# Fact
%% or Theory row in AcceptanceTests.ListStreams.cs.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_acceptance_list_streams).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([all/0]).
-export([
    'Can_list_streams__stream'/1,
    'Can_list_streams__slash'/1,
    'Can_list_streams__percent'/1,
    'Can_list_streams_starting_with__stream'/1,
    'Can_list_streams_starting_with__slash'/1,
    'Can_list_streams_starting_with__percent'/1,
    'Can_list_streams_ending_with__stream'/1,
    'Can_list_streams_ending_with__slash'/1,
    'Can_list_streams_ending_with__percent'/1,
    'When_list_streams_after_deletion_empty_results_should_not_be_returned'/1
]).

-define(A, sql_stream_store_acceptance).

all() ->
    [Name || {Name, 1} <- ?MODULE:module_info(exports), Name =/= module_info, Name =/= all].

'Can_list_streams__stream'(Config) ->
    list_all(Config, <<"stream">>).

'Can_list_streams__slash'(Config) ->
    list_all(Config, <<"stream/1">>).

'Can_list_streams__percent'(Config) ->
    list_all(Config, <<"stream%1">>).

'Can_list_streams_starting_with__stream'(Config) ->
    list_starting(Config, <<"stream">>).

'Can_list_streams_starting_with__slash'(Config) ->
    list_starting(Config, <<"stream/1">>).

'Can_list_streams_starting_with__percent'(Config) ->
    list_starting(Config, <<"stream%1">>).

'Can_list_streams_ending_with__stream'(Config) ->
    list_ending(Config, <<"stream">>).

'Can_list_streams_ending_with__slash'(Config) ->
    list_ending(Config, <<"stream/1">>).

'Can_list_streams_ending_with__percent'(Config) ->
    list_ending(Config, <<"stream%1">>).

'When_list_streams_after_deletion_empty_results_should_not_be_returned'(Config) ->
    {ok, _} = ?A:append(Config, "stream-1", ?EXPECTED_VERSION_ANY, ?A:messages([1])),
    {ok, _} = ?A:append(Config, "stream-2", ?EXPECTED_VERSION_ANY, ?A:messages([2])),
    ok = sql_stream_store:delete_stream(?A:store(Config), <<"stream-1">>, ?EXPECTED_VERSION_ANY),
    {ok, Page} = list_anything(Config, 100),
    false = lists:member(undefined, Page#list_streams_page.stream_ids),
    false = lists:member(<<"stream-1">>, Page#list_streams_page.stream_ids).

list_all(Config, Prefix) ->
    ok = seed(Config, fun(I) -> join(Prefix, I) end),
    {ok, First} = list_anything(Config, 10),
    page_ids(First, [join(Prefix, I) || I <- lists:seq(0, 9)]),
    {ok, Second} = sql_stream_store:list_next(First),
    page_ids(Second, [join(Prefix, I) || I <- lists:seq(10, 19)]),
    {ok, Third} = sql_stream_store:list_next(Second),
    page_ids(Third, [join(Prefix, I) || I <- lists:seq(20, 29)]),
    {ok, Last} = sql_stream_store:list_next(Third),
    0 = length(Last#list_streams_page.stream_ids).

list_starting(Config, Prefix) ->
    ok = lists:foreach(
        fun(I) ->
            {ok, _} = ?A:append(Config, join(Prefix, I), ?EXPECTED_VERSION_NO_STREAM, []),
            {ok, _} = ?A:append(Config, join(<<"not-stream">>, I), ?EXPECTED_VERSION_NO_STREAM, [])
        end,
        lists:seq(0, 29)
    ),
    {ok, First} = list_pattern(Config, {starts_with, Prefix}, 10),
    page_ids(First, [join(Prefix, I) || I <- lists:seq(0, 9)]),
    {ok, Second} = sql_stream_store:list_next(First),
    page_ids(Second, [join(Prefix, I) || I <- lists:seq(10, 19)]),
    {ok, Third} = sql_stream_store:list_next(Second),
    page_ids(Third, [join(Prefix, I) || I <- lists:seq(20, 29)]),
    {ok, Last} = sql_stream_store:list_next(Third),
    0 = length(Last#list_streams_page.stream_ids).

list_ending(Config, Postfix) ->
    ok = lists:foreach(
        fun(I) ->
            {ok, _} = ?A:append(Config, ended(I, Postfix), ?EXPECTED_VERSION_NO_STREAM, []),
            {ok, _} = ?A:append(Config, ended(I, <<"stream-not">>), ?EXPECTED_VERSION_NO_STREAM, [])
        end,
        lists:seq(0, 29)
    ),
    {ok, First} = list_pattern(Config, {ends_with, Postfix}, 10),
    page_ids(First, [ended(I, Postfix) || I <- lists:seq(0, 9)]),
    {ok, Second} = sql_stream_store:list_next(First),
    page_ids(Second, [ended(I, Postfix) || I <- lists:seq(10, 19)]),
    {ok, Third} = sql_stream_store:list_next(Second),
    page_ids(Third, [ended(I, Postfix) || I <- lists:seq(20, 29)]),
    {ok, Last} = sql_stream_store:list_next(Third),
    0 = length(Last#list_streams_page.stream_ids).

seed(Config, IdFun) ->
    lists:foreach(
        fun(I) ->
            {ok, _} = ?A:append(Config, IdFun(I), ?EXPECTED_VERSION_NO_STREAM, [])
        end,
        lists:seq(0, 29)
    ).

list_anything(Config, MaxCount) ->
    sql_stream_store:list_streams(?A:store(Config), MaxCount, undefined).

list_pattern(Config, Pattern, MaxCount) ->
    sql_stream_store:list_streams(?A:store(Config), Pattern, MaxCount, undefined).

page_ids(#list_streams_page{stream_ids = Ids}, Expected) ->
    Expected = Ids.

join(Prefix, I) ->
    <<Prefix/binary, "-", (integer_to_binary(I))/binary>>.

ended(I, Postfix) ->
    <<(integer_to_binary(I))/binary, "-", Postfix/binary>>.
