%%%-------------------------------------------------------------------
%% @doc First-match HAL routes.
%%
%% Cowboy has one catch-all. Matching stays here so a later template
%% cannot skip an earlier one. Order is the plan's order.
%%
%% `{position}` is an int64, optional sign. Overflow or junk does not
%% match that route. `-1` matches. `/docs` does not match docs.
%% `/streams/{streamId}/metadata` is the literal, before `{p}`.
%%
%% Route 7 has no constraint. Guid, then int, is the handler's split
%% after the allow-list. A trailing slash is a segment. Do not strip it.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_routes).

-export([match/1, allowed/1]).

-define(GET_OPTIONS_HEAD, <<"GET,OPTIONS,HEAD">>).
-define(STREAM, <<"POST,GET,DELETE,OPTIONS,HEAD">>).
-define(METADATA, <<"GET,POST,OPTIONS,HEAD">>).
-define(MESSAGE, <<"GET,DELETE,OPTIONS,HEAD">>).

-spec match(binary()) ->
    index
    | {docs, binary()}
    | all_stream
    | {all_stream_message, integer()}
    | browser
    | {stream, binary()}
    | {metadata, binary()}
    | {message, binary(), binary()}
    | nomatch.
match(Path) when is_binary(Path) ->
    match_segments(segments(Path)).

%% Index is exact `/`, not a prefix. Checked last. `/` splits to one
%% empty piece; that piece is not a template parameter.
match_segments([<<"docs">>, Doc]) when Doc =/= <<>> ->
    {docs, Doc};
match_segments([<<"stream">>]) ->
    all_stream;
match_segments([<<"stream">>, Position]) when Position =/= <<>> ->
    case sql_stream_store_hal_parse:int64(Position) of
        {ok, N} ->
            {all_stream_message, N};
        error ->
            nomatch
    end;
match_segments([<<"streams">>]) ->
    browser;
match_segments([<<"streams">>, Id]) when Id =/= <<>> ->
    {stream, Id};
match_segments([<<"streams">>, Id, <<"metadata">>]) when Id =/= <<>> ->
    {metadata, Id};
match_segments([<<"streams">>, Id, P]) when Id =/= <<>>, P =/= <<>> ->
    {message, Id, P};
match_segments([<<>>]) ->
    index;
match_segments(_) ->
    nomatch.

-spec allowed(
    index
    | {docs, binary()}
    | all_stream
    | {all_stream_message, integer()}
    | browser
    | {stream, binary()}
    | {metadata, binary()}
    | {message, binary(), binary()}
) -> binary().
allowed(index) ->
    ?GET_OPTIONS_HEAD;
allowed({docs, _}) ->
    ?GET_OPTIONS_HEAD;
allowed(all_stream) ->
    ?GET_OPTIONS_HEAD;
allowed({all_stream_message, _}) ->
    ?GET_OPTIONS_HEAD;
allowed(browser) ->
    ?GET_OPTIONS_HEAD;
allowed({stream, _}) ->
    ?STREAM;
allowed({metadata, _}) ->
    ?METADATA;
allowed({message, _, _}) ->
    ?MESSAGE.

segments(Path) ->
    case binary:split(Path, <<"/">>, [global]) of
        [<<>> | Rest] ->
            Rest;
        Rest ->
            Rest
    end.
