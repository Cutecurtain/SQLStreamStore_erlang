%%%-------------------------------------------------------------------
%% @doc Phase 0 spike handler. Not the HAL pipeline.
%%
%% One plain Cowboy handler. Not `cowboy_rest`. Cowboy has a single
%% catch-all route so it cannot skip an earlier template.
%%
%% `GET /spike` is 308 with a relative `Location` and `Content-Length`.
%% The body is empty and is not chunked. Any other path is a small
%% `Content-Length` body so a client that follows the 308 does not
%% come back as 308, and so the test client can be shown to read a
%% body. This is not a route.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_hal_handler).

-export([init/2, spike_path/0, spike_location/0, non_redirect_body/0]).

-define(SPIKE_PATH, <<"/spike">>).
-define(SPIKE_LOCATION, <<"../streams/a-stream?d=b&p=-1&m=20">>).
-define(NON_REDIRECT_BODY, <<"not-a-redirect">>).

-spec spike_path() -> binary().
spike_path() ->
    ?SPIKE_PATH.

-spec spike_location() -> binary().
spike_location() ->
    ?SPIKE_LOCATION.

-spec non_redirect_body() -> binary().
non_redirect_body() ->
    ?NON_REDIRECT_BODY.

init(Req0, State) ->
    Req = case cowboy_req:path(Req0) of
        ?SPIKE_PATH ->
            reply(308, #{<<"location">> => ?SPIKE_LOCATION}, <<>>, Req0);
        _Path ->
            reply(200, #{}, ?NON_REDIRECT_BODY, Req0)
    end,
    {ok, Req, State}.

%% `cowboy_req:reply/4` sets `Content-Length` from the body. Set it
%% explicitly as well. Do not set `transfer-encoding`. Do not chunk.
reply(Status, Headers, Body, Req) ->
    cowboy_req:reply(
        Status,
        Headers#{<<"content-length">> => integer_to_binary(iolist_size(Body))},
        Body,
        Req
    ).
