%%%-------------------------------------------------------------------
%% @doc HAL link lists.
%%
%% `href` is a root-relative path without a leading slash, then the
%% prefix. `templated` is emitted only when the href contains a
%% `{...}` template. `title` is omitted when there is none. One link
%% for a rel is an object. Every list ends with one `curies` object.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_links).

%% `link/2` is an auto-imported BIF. This module's function is the HAL link.
-compile({no_auto_import, [link/2]}).

-export([index/0, link/2, link/3, curies/1]).

-define(HAL_JSON, <<"application/hal+json">>).
-define(TEXT_MARKDOWN, <<"text/markdown">>).

%% Index links are frozen from the empty path. Prefix is `./`.
-spec index() -> {object, [{binary(), term()}]}.
index() ->
    Prefix = <<"./">>,
    sql_stream_store_hal_json:object([
        {<<"streamStore:index">>, link(<<Prefix/binary>>, <<"Index">>)},
        {<<"self">>, link(<<Prefix/binary>>, <<"Index">>)},
        {<<"streamStore:find">>, link(<<Prefix/binary, "streams/{streamId}">>, <<"Find a Stream">>)},
        {<<"streamStore:feed-browser">>, link(<<Prefix/binary, "streams{?p,t,m}">>, <<"Browse Streams">>)},
        {<<"streamStore:feed">>, link(<<Prefix/binary, "stream">>, undefined)},
        {<<"curies">>, curies(Prefix)}
    ]).

-spec link(binary(), binary() | undefined) -> {object, [{binary(), term()}]}.
link(Href, Title) ->
    link(Href, Title, ?HAL_JSON).

-spec link(binary(), binary() | undefined, binary()) -> {object, [{binary(), term()}]}.
link(Href, Title, Type) ->
    sql_stream_store_hal_json:object([
        {<<"href">>, Href},
        {<<"templated">>, templated(Href)},
        {<<"type">>, Type},
        {<<"title">>, Title}
    ]).

-spec curies(binary()) -> {object, [{binary(), term()}]}.
curies(Prefix) ->
    Href = <<Prefix/binary, "docs/{rel}">>,
    sql_stream_store_hal_json:object([
        {<<"href">>, Href},
        {<<"templated">>, true},
        {<<"type">>, ?TEXT_MARKDOWN},
        {<<"name">>, <<"streamStore">>},
        {<<"title">>, <<"Documentation">>},
        {<<"hreflang">>, <<"en">>}
    ]).

%% Halcyon `{.+}`: a `{` then at least one character then `}`.
%% `false` is not emitted. The key is omitted.
templated(Href) ->
    case binary:match(Href, <<"{">>) of
        nomatch ->
            undefined;
        {Pos, 1} ->
            RestLen = byte_size(Href) - Pos - 1,
            case binary:match(Href, <<"}">>, [{scope, {Pos + 1, RestLen}}]) of
                {End, 1} when End > Pos + 1 ->
                    true;
                _ ->
                    undefined
            end
    end.
