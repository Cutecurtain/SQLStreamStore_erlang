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

-export([encode/1, object/1, decode/1]).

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

%% Objects stay `{object, [{Key, Value}]}` so key order is the file
%% order. `json:decode/1` would sort a small map. Arrays stay lists.
%% A non-empty tail is a failed parse. Callers map that to
%% `JsonReaderException`.
-spec decode(binary()) -> term().
decode(Bin) when is_binary(Bin) ->
    {Value, ok, Rest} = json:decode(Bin, ok, #{
        object_finish => fun(Acc, OldAcc) ->
            {{object, lists:reverse(Acc)}, OldAcc}
        end
    }),
    case Rest of
        <<>> ->
            Value;
        _ ->
            error(bad_json)
    end.
