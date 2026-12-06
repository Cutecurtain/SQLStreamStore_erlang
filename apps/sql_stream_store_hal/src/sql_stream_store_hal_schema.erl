%%%-------------------------------------------------------------------
%% @doc Embedded JSON schemas copied into `priv/schema`.
%%
%% The body is the parsed object, not a string, and not wrapped in
%% `_links`. Key order is the file order. Cache key is the rel name.
%% `append`, `delete-stream`, `delete-message`, and `metadata` are
%% loaded by name.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_schema).

-export([get/1]).

-spec get(binary()) -> {object, [{binary(), term()}]}.
get(Name) when is_binary(Name) ->
    Key = {?MODULE, Name},
    case persistent_term:get(Key, undefined) of
        undefined ->
            Schema = load(Name),
            persistent_term:put(Key, Schema),
            Schema;
        Schema ->
            Schema
    end.

load(Name) ->
    Path = filename:join([priv_dir(), "schema", binary_to_list(Name) ++ ".schema.json"]),
    {ok, Bin} = file:read_file(Path),
    case sql_stream_store_hal_json:decode(Bin) of
        {object, _} = Schema ->
            Schema;
        Other ->
            error({schema, Name, Other})
    end.

priv_dir() ->
    case code:priv_dir(sql_stream_store_hal) of
        {error, Reason} ->
            error({priv_dir, Reason});
        Dir ->
            Dir
    end.
