%%%-------------------------------------------------------------------
%% @doc JSON string encoding matching `SimpleJson.SerializeString`.
%%
%% The escape table is exactly `"`, `\`, `\b`, `\f`, `\n`, `\r`, and
%% `\t`. A character below 32 that is not in that set is left as-is.
%% Do not emit `\u00XX`. A wider escape changes metadata message ids.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_json).

-export([string/1]).

-spec string(binary()) -> binary().
string(Bin) when is_binary(Bin) ->
    <<"\"", (escape(Bin, <<>>))/binary, "\"">>.

escape(<<>>, Acc) ->
    Acc;
escape(<<$", Rest/binary>>, Acc) ->
    escape(Rest, <<Acc/binary, $\\, $">>);
escape(<<$\\, Rest/binary>>, Acc) ->
    escape(Rest, <<Acc/binary, $\\, $\\>>);
escape(<<$\b, Rest/binary>>, Acc) ->
    escape(Rest, <<Acc/binary, $\\, $b>>);
escape(<<$\f, Rest/binary>>, Acc) ->
    escape(Rest, <<Acc/binary, $\\, $f>>);
escape(<<$\n, Rest/binary>>, Acc) ->
    escape(Rest, <<Acc/binary, $\\, $n>>);
escape(<<$\r, Rest/binary>>, Acc) ->
    escape(Rest, <<Acc/binary, $\\, $r>>);
escape(<<$\t, Rest/binary>>, Acc) ->
    escape(Rest, <<Acc/binary, $\\, $t>>);
escape(<<C, Rest/binary>>, Acc) ->
    escape(Rest, <<Acc/binary, C>>).

-ifdef(TEST).

-include_lib("eunit/include/eunit.hrl").

%% Exact text, including the surrounding quotes. `<<1>>` is below 32 and
%% is not one of the seven escaped characters, so it must stay raw.
escape_test_() ->
    [
        {"quote", ?_assertEqual(<<"\"\\\"\"">>, string(<<"\"">>))},
        {"backslash", ?_assertEqual(<<"\"\\\\\"">>, string(<<"\\">>))},
        {"newline", ?_assertEqual(<<"\"\\n\"">>, string(<<"\n">>))},
        {"tab", ?_assertEqual(<<"\"\\t\"">>, string(<<"\t">>))},
        {"backspace", ?_assertEqual(<<"\"\\b\"">>, string(<<"\b">>))},
        {"formfeed", ?_assertEqual(<<"\"\\f\"">>, string(<<"\f">>))},
        {"carriage return", ?_assertEqual(<<"\"\\r\"">>, string(<<"\r">>))},
        {"unescaped control", ?_assertEqual(<<$", 1, $">>, string(<<1>>))},
        {"combined", ?_assertEqual(
            <<"\"a\\\"b\\\\c\\n\\t\\b\\f\\r", 1, "\"">>,
            string(<<"a\"b\\c\n\t\b\f\r", 1>>)
        )}
    ].

-endif.
