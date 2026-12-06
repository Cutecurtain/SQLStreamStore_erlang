%%%-------------------------------------------------------------------
%% @doc Compact HAL JSON.
%%
%% OTP `json`. No jsx, jiffy, or thoas. Integers stay integers.
%% `true` / `false` stay booleans. A key whose value is `undefined`
%% or `null` is omitted. Do not emit JSON `null` for an omitted
%% property.
%%
%% Objects are `{object, [{Key, Value}]}` so key order is the pair
%% order. Map encoding would sort a small map. State, then `_links`,
%% then `_embedded` stays readable against C#.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_json).

-export([encode/1, object/1]).

-spec encode(term()) -> binary().
encode(Term) ->
    iolist_to_binary(json:encode(Term, fun encode_term/2)).

-spec object([{binary(), term()}]) -> {object, [{binary(), term()}]}.
object(Pairs) when is_list(Pairs) ->
    {object, [Pair || {_, Value} = Pair <- Pairs, Value =/= undefined, Value =/= null]}.

encode_term({object, Pairs}, Encode) when is_list(Pairs) ->
    json:encode_key_value_list(Pairs, Encode);
encode_term(Value, Encode) ->
    json:encode_value(Value, Encode).
