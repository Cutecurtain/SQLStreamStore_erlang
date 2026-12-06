%%%-------------------------------------------------------------------
%% @doc Port of `DocumentationTests`.
%%
%% One new in-memory store and one listener on port 0 per testcase.
%% Default `Accept` is `application/hal+json`. A test header replaces
%% it. Does not follow redirects.
%%
%% The theory byte-compares the four markdown rels for `text/markdown`,
%% `text/markdown; charset=utf-8`, and `*/*`. The expected bytes are
%% the copied schema files, not a reformatted copy.
%% @end
%%%-------------------------------------------------------------------

-module(documentation_SUITE).

-export([suite/0, all/0, init_per_testcase/2, end_per_testcase/2]).
-export([documentation_not_found/1, documentation/1]).

suite() ->
    [{timetrap, {seconds, 60}}].

all() ->
    [documentation_not_found, documentation].

init_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:init(Config).

end_per_testcase(_Case, Config) ->
    sql_stream_store_hal_fixture:finish(Config).

%% Dictionary insertion order, then the three markdown media types.
%% 4 rels x 3 accepts = 12 rows.
cases() ->
    Rels = [<<"append">>, <<"delete-stream">>, <<"delete-message">>, <<"metadata">>],
    Accepts = [
        <<"text/markdown">>,
        <<"text/markdown; charset=utf-8">>,
        <<"*/*">>
    ],
    [{Rel, Accept} || Rel <- Rels, Accept <- Accepts].

%% Random guid, `Accept: text/markdown`. 404 empty. Not a HAL body.
documentation_not_found(Config) ->
    Guid = sql_stream_store_hal_fixture:new_guid(),
    Path = <<"/docs/", Guid/binary>>,
    {ok, 404, Headers, <<>>} = request(Config, <<"GET">>, Path, [
        {<<"accept">>, <<"text/markdown">>}
    ]),
    false = has_header(<<"content-type">>, Headers),
    <<"0">> = header(<<"content-length">>, Headers),
    false = has_header(<<"etag">>, Headers).

documentation(Config) ->
    lists:foreach(
        fun({Rel, Accept}) ->
            row(Rel, Accept, fun() ->
                Path = <<"/docs/", Rel/binary>>,
                {ok, 200, Headers, Body} = request(Config, <<"GET">>, Path, [
                    {<<"accept">>, Accept}
                ]),
                Expected = read_md(Rel),
                true = byte_size(Expected) > 0,
                Expected = Body,
                <<"text/markdown; charset=utf-8">> = header(<<"content-type">>, Headers),
                nomatch = binary:match(header(<<"content-type">>, Headers), <<"hal+json">>),
                Length = integer_to_binary(byte_size(Body)),
                Length = header(<<"content-length">>, Headers),
                false = has_header(<<"etag">>, Headers),
                false = has_header(<<"location">>, Headers),
                false = has_header(<<"transfer-encoding">>, Headers)
            end)
        end,
        cases()
    ).

read_md(Rel) ->
    Path = filename:join([
        code:priv_dir(sql_stream_store_hal),
        "schema",
        binary_to_list(Rel) ++ ".schema.md"
    ]),
    {ok, Bin} = file:read_file(Path),
    Bin.

request(Config, Method, Path, Headers) ->
    sql_stream_store_hal_fixture:request(Config, Method, Path, Headers).

header(Name, Headers) ->
    sql_stream_store_hal_fixture:header(Name, Headers).

has_header(Name, Headers) ->
    sql_stream_store_hal_fixture:has_header(Name, Headers).

row(Rel, Accept, Fun) ->
    try
        Fun()
    catch
        Class:Reason:Stack ->
            ct:pal("row ~s ~s failed ~p:~p", [Rel, Accept, Class, Reason]),
            erlang:raise(Class, Reason, Stack)
    end.
