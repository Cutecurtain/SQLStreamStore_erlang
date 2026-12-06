%%%-------------------------------------------------------------------
%% @doc `GET /streams`. The stream browser.
%%
%% No Accept check. A navigation `Accept: text/html` is still 200.
%% No ETag. No `Cache-Control`. No 308.
%%
%% `t=s` and `t=S` are starts-with. `t=e` and `t=E` are ends-with.
%% Links still write lowercase `s` and `e`. Any other `t`, including
%% missing, is anything, and `p` is ignored. `p` missing with `t=s`
%% is starts-with of empty, not anything.
%%
%% Anything is `list_streams/3`. A pattern is `list_streams/4`.
%% Do not call `list_next`. The handler is not the store process,
%% and the page fun would call back into the store.
%%
%% `m` that parses to `=< 0` is 400 before the call. A positive `m`
%% is not capped at 100. Unparseable `m` is 100.
%%
%% One `next`, and only when the page token is not `undefined`. Its
%% `c` is that page token, not the request token. Self still uses
%% the request token, including `&c=` when the request had none.
%% The browse rel is that concrete self URL. There is no
%% `streams{?p,t,m}` on this resource.
%%
%% List-link query values are percent-encoded. Unreserved characters
%% stay as written. This is not stream-id encoding. Do not replace
%% `/` with `%2f` before encoding, or a pattern of `a/b` becomes
%% `%252f` and does not round-trip.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_browser).

-include_lib("sql_stream_store_common/include/sql_stream_store.hrl").

-export([get/1]).

-define(HAL_JSON, <<"application/hal+json">>).
-define(DEFAULT_MAX, 100).

-spec get(map()) -> {integer(), map(), binary()}.
get(Ctx) ->
    case params(query(Ctx)) of
        {error, bad_max} ->
            %% No store call. A positive max is not capped.
            bad_max();
        {ok, Params} ->
            list(Ctx, Params)
    end.

params(Query) ->
    case max_count(Query) of
        error ->
            {error, bad_max};
        {ok, Max} ->
            {ok, #{
                pattern => pattern(Query),
                max => Max,
                token => token(Query)
            }}
    end.

%% Parsed int32, including `=< 0`. Missing or unparseable is 100.
max_count(Query) ->
    case qget(Query, $m) of
        {ok, Value} ->
            case sql_stream_store_hal_parse:int32(Value) of
                {ok, N} when N > 0 ->
                    {ok, N};
                {ok, _NonPositive} ->
                    error;
                error ->
                    {ok, ?DEFAULT_MAX}
            end;
        error ->
            {ok, ?DEFAULT_MAX}
    end.

%% `S` and `E` count. Links still write lowercase. Anything else,
%% including a missing `t`, ignores `p`.
pattern(Query) ->
    case type_letter(Query) of
        <<"s">> ->
            {starts_with, pattern_value(Query)};
        <<"e">> ->
            {ends_with, pattern_value(Query)};
        anything ->
            anything
    end.

type_letter(Query) ->
    case qget(Query, $t) of
        {ok, <<"s">>} ->
            <<"s">>;
        {ok, <<"S">>} ->
            <<"s">>;
        {ok, <<"e">>} ->
            <<"e">>;
        {ok, <<"E">>} ->
            <<"e">>;
        _ ->
            anything
    end.

%% Missing `p` with a real type is empty, not anything.
pattern_value(Query) ->
    case qget(Query, $p) of
        {ok, Value} ->
            Value;
        error ->
            <<>>
    end.

%% Absent is `undefined`. `c=` is the empty string. The store treats
%% those differently. The link renders both as `&c=`.
token(Query) ->
    case qget(Query, $c) of
        {ok, Value} ->
            Value;
        error ->
            undefined
    end.

%% `D` matches `d`. `dd` does not. Lower form first, then upper.
qget(Query, Char) when is_integer(Char) ->
    Lower = string:lowercase(<<Char>>),
    Upper = string:uppercase(<<Char>>),
    case maps:find(Lower, Query) of
        {ok, Value} ->
            {ok, Value};
        error ->
            maps:find(Upper, Query)
    end.

list(Ctx, #{pattern := Pattern, max := Max, token := Token}) ->
    case list_page(store(Ctx), Pattern, Max, Token) of
        {ok, #list_streams_page{stream_ids = Ids, continuation_token = PageToken}} ->
            page(Ctx, Pattern, Max, Token, Ids, PageToken);
        {error, Reason} ->
            error(Reason)
    end.

%% Anything stays on the 3-arity callback. Do not pass `anything`
%% to the 4-arity form. Do not call the page's `next` fun.
list_page(Store, anything, Max, Token) ->
    sql_stream_store:list_streams(Store, Max, Token);
list_page(Store, Pattern, Max, Token) ->
    sql_stream_store:list_streams(Store, Pattern, Max, Token).

page(Ctx, Pattern, Max, RequestToken, Ids, PageToken) ->
    Path = path(Ctx),
    Self = list_href(Pattern, Max, RequestToken),
    Body = sql_stream_store_hal_json:encode(sql_stream_store_hal_json:object([
        {<<"continuationToken">>, omit_undefined(PageToken)},
        {<<"_links">>, links(Path, Self, list_href(Pattern, Max, PageToken), PageToken)},
        {<<"_embedded">>, sql_stream_store_hal_json:object([
            {<<"streamStore:feed">>, [feed(Path, Id) || Id <- Ids]}
        ])}
    ])),
    %% No ETag. No Cache-Control. The pipeline adds Content-Length.
    {200, #{<<"content-type">> => ?HAL_JSON}, Body}.

%% Omitted only when the page token is `undefined`. `<<"0">>` is a
%% token. The in-memory empty page uses that, not `undefined`.
omit_undefined(undefined) ->
    undefined;
omit_undefined(Token) when is_binary(Token) ->
    Token.

links(Path, Self, NextHref, PageToken) ->
    Prefix = sql_stream_store_hal_links:prefix(Path),
    Items = [
        {<<"streamStore:index">>, Prefix, <<"Index">>},
        {<<"streamStore:find">>, <<Prefix/binary, "streams/{streamId}">>, <<"Find a Stream">>}
    ] ++ next_item(Prefix, NextHref, PageToken) ++ [
        %% Concrete list URL. Not `streams{?p,t,m}`. No title, so
        %% self copies an untitled link. Prefix for `/streams` is `""`.
        {<<"streamStore:feed-browser">>, <<Prefix/binary, Self/binary>>, undefined},
        {<<"self">>, <<Prefix/binary, Self/binary>>, undefined}
    ],
    Pairs = [
        {Rel, sql_stream_store_hal_links:link(<<Href/binary>>, Title)}
     || {Rel, Href, Title} <- Items
    ],
    sql_stream_store_hal_json:object(Pairs ++ [
        {<<"curies">>, sql_stream_store_hal_links:curies(Prefix)}
    ]).

%% One next. The href was built with the page token. A request token
%% does not add a second next, and it is not written into this one.
next_item(Prefix, NextHref, PageToken) when is_binary(PageToken) ->
    [{<<"next">>, <<Prefix/binary, NextHref/binary>>, undefined}];
next_item(_Prefix, _NextHref, _Undefined) ->
    [].

%% No state. Feed and self use the path encoding, not the query
%% encoding. Title is the raw id. Curies use the page prefix.
feed(Path, Id) when is_binary(Id) ->
    Prefix = sql_stream_store_hal_links:prefix(Path),
    Encoded = sql_stream_store_hal_parse:encode_stream_id(Id),
    Href = <<Prefix/binary, "streams/", Encoded/binary>>,
    sql_stream_store_hal_json:object([
        {<<"_links">>, sql_stream_store_hal_json:object([
            {<<"streamStore:feed">>, sql_stream_store_hal_links:link(Href, Id)},
            {<<"self">>, sql_stream_store_hal_links:link(Href, Id)},
            {<<"curies">>, sql_stream_store_hal_links:curies(Prefix)}
        ])}
    ]).

%% 3-argument list form, which this resource always uses.
%% `anything` interpolates a null value as empty. A missing request
%% token is the same empty `&c=`.
list_href(Pattern, Max, Token) ->
    {Value, Type} = pattern_query(Pattern),
    iolist_to_binary([
        <<"streams?p=">>, query_encode(Value),
        <<"&t=">>, query_encode(Type),
        <<"&m=">>, query_encode(integer_to_binary(Max)),
        <<"&c=">>, query_encode(token_text(Token))
    ]).

pattern_query(anything) ->
    {<<>>, <<>>};
pattern_query({starts_with, Value}) ->
    {Value, <<"s">>};
pattern_query({ends_with, Value}) ->
    {Value, <<"e">>}.

token_text(undefined) ->
    <<>>;
token_text(Token) when is_binary(Token) ->
    Token.

%% `EscapeDataString`. Unreserved bytes stay as written, so `p=a`,
%% `m=100`, and an empty value do not change. `%` becomes `%25`.
%% `/` becomes `%2f`, once. Not the stream-id `%252f` form.
query_encode(Bin) when is_binary(Bin) ->
    << <<(query_byte(B))/binary>> || <<B>> <= Bin >>.

query_byte(B)
    when (B >= $A andalso B =< $Z);
         (B >= $a andalso B =< $z);
         (B >= $0 andalso B =< $9);
         B =:= $-; B =:= $_; B =:= $.; B =:= $~ ->
    <<B>>;
query_byte(B) ->
    Hex = string:lowercase(integer_to_binary(B, 16)),
    Padded = case byte_size(Hex) of
        1 ->
            <<$0, Hex/binary>>;
        _ ->
            Hex
    end,
    <<$%, Padded/binary>>.

bad_max() ->
    Body = sql_stream_store_hal_json:encode(sql_stream_store_hal_json:object([
        {<<"type">>, <<"ArgumentException">>},
        {<<"title">>, <<"Bad format.">>},
        {<<"detail">>, <<"'m' must be greater than 0.">>}
    ])),
    {400, #{<<"content-type">> => ?HAL_JSON}, Body}.

path(#{req := Req}) ->
    cowboy_req:path(Req).

query(#{query := Query}) ->
    Query.

store(#{state := #{store := Store}}) ->
    Store.
