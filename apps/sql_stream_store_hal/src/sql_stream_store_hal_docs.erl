%%%-------------------------------------------------------------------
%% @doc `GET /docs/{rel}`.
%%
%% The body is the file bytes in `priv/schema`. Do not re-encode them.
%% No HAL envelope. No ETag.
%%
%% Accept has already allowed `text/markdown`, `application/schema+json`,
%% or `*/*`. Selection comma-splits that header, same as the Accept
%% gate, then orders by quality. A missing quality is `1.0`. The first
%% embedded file that exists wins. C# does not split, so a combined
%% header 404s after Accept has already allowed it. Split.
%%
%% `*/*` and `*` select markdown. `application/schema+json` selects
%% the JSON file. `Content-Type` matches the selected file.
%% `text/markdown; charset=utf-8` for markdown. `application/schema+json`
%% for JSON. An unknown rel falls through to 404 empty.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_docs).

-export([get/2]).

-define(MARKDOWN_TYPE, <<"text/markdown; charset=utf-8">>).
-define(SCHEMA_TYPE, <<"application/schema+json">>).

-spec get(binary(), map()) ->
    {200, #{binary() => binary()}, binary()} | fallthrough.
get(Rel, #{req := Req}) when is_binary(Rel) ->
    case cowboy_req:header(<<"accept">>, Req) of
        undefined ->
            fallthrough;
        Header ->
            case first_file(Rel, ordered(Header)) of
                {ok, ContentType, Body} ->
                    {200, #{<<"content-type">> => ContentType}, Body};
                error ->
                    fallthrough
            end
    end.

%% Higher quality first. Equal quality keeps header order.
ordered(Header) ->
    Parts = binary:split(Header, <<",">>, [global]),
    lists:keysort(1, parse_parts(Parts, 1, [])).

parse_parts([], _Index, Acc) ->
    Acc;
parse_parts([Part | Rest], Index, Acc) ->
    Next = case parse_part(string:trim(Part)) of
        {ok, Type, Quality} ->
            [{{-Quality, Index}, Type} | Acc];
        error ->
            Acc
    end,
    parse_parts(Rest, Index + 1, Next).

parse_part(<<>>) ->
    error;
parse_part(Part) ->
    [TypeBin | Params] = binary:split(Part, <<";">>, [global]),
    Type = string:lowercase(string:trim(TypeBin)),
    case Type of
        <<>> ->
            error;
        _ ->
            case quality(Params) of
                {ok, Q} ->
                    {ok, Type, Q};
                error ->
                    error
            end
    end.

quality(Params) ->
    case q_param(Params) of
        {ok, undefined} ->
            {ok, 1.0};
        {ok, Value} ->
            parse_q(string:trim(Value));
        error ->
            error
    end.

q_param([]) ->
    {ok, undefined};
q_param([Param | Rest]) ->
    case string:trim(Param) of
        <<>> ->
            q_param(Rest);
        Trimmed ->
            case binary:split(Trimmed, <<"=">>) of
                [Name, Value] ->
                    case string:lowercase(string:trim(Name)) of
                        <<"q">> ->
                            {ok, Value};
                        _ ->
                            q_param(Rest)
                    end;
                _ ->
                    %% A parameter without `=` fails the media-type parse.
                    %% C# `TryParse` drops that entry.
                    error
            end
    end.

parse_q(Value) ->
    case to_quality(Value) of
        {ok, Q} when Q >= 0.0, Q =< 1.0 ->
            {ok, Q};
        _ ->
            error
    end.

to_quality(Value) ->
    List = binary_to_list(Value),
    case string:to_float(List) of
        {Q, []} ->
            {ok, Q};
        {error, no_float} ->
            case string:to_integer(List) of
                {N, []} ->
                    {ok, float(N)};
                _ ->
                    error
            end;
        _ ->
            error
    end.

first_file(_Rel, []) ->
    error;
first_file(Rel, [{_Key, Type} | Rest]) ->
    case extension(Type) of
        undefined ->
            first_file(Rel, Rest);
        {Ext, ContentType} ->
            case read_doc(Rel, Ext) of
                {ok, Body} ->
                    {ok, ContentType, Body};
                error ->
                    first_file(Rel, Rest)
            end
    end.

extension(<<"application/schema+json">>) ->
    {<<"json">>, ?SCHEMA_TYPE};
extension(<<"text/markdown">>) ->
    {<<"md">>, ?MARKDOWN_TYPE};
extension(<<"*/*">>) ->
    {<<"md">>, ?MARKDOWN_TYPE};
extension(<<"*">>) ->
    {<<"md">>, ?MARKDOWN_TYPE};
extension(_) ->
    undefined.

read_doc(Rel, Ext) ->
    case safe_rel(Rel) of
        true ->
            Name = <<Rel/binary, ".schema.", Ext/binary>>,
            Path = filename:join([priv_dir(), "schema", binary_to_list(Name)]),
            case file:read_file(Path) of
                {ok, Bin} ->
                    {ok, Bin};
                {error, enoent} ->
                    error;
                {error, Reason} ->
                    error({docs, Rel, Reason})
            end;
        false ->
            error
    end.

%% One path segment of the six rel names, or a guid that will miss.
%% `.` would let `..` leave `priv/schema`. Do not open that.
safe_rel(Rel) when is_binary(Rel), byte_size(Rel) > 0 ->
    lists:all(fun safe_char/1, binary_to_list(Rel));
safe_rel(_) ->
    false.

safe_char(C) when C >= $a, C =< $z; C >= $0, C =< $9; C =:= $- ->
    true;
safe_char(_) ->
    false.

priv_dir() ->
    case code:priv_dir(sql_stream_store_hal) of
        {error, Reason} ->
            error({priv_dir, Reason});
        Dir ->
            Dir
    end.
