%%%-------------------------------------------------------------------
%% @doc Connection helpers that a compiled release can call.
%%
%% The 30 second command timeout and `odbc:disconnect` used to live in
%% the test container module. That module is not on the production path.
%% Docker start, create, and connect stay in the test module.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_mssql_conn).

-compile({nowarn_deprecated_function, [{odbc, disconnect, 1}]}).

-export([command_timeout/0, disconnect/1]).

%% Command timeout. Also used as the odbc connect timeout by the test
%% container. `LoginTimeout` in the connection string is SQLSTATE 01S00.
-define(COMMAND_TIMEOUT_MS, 30000).

-spec command_timeout() -> pos_integer().
command_timeout() ->
    ?COMMAND_TIMEOUT_MS.

%% The caller owns the reference. A failed disconnect must not hide the
%% query result that already happened.
-spec disconnect(pid()) -> ok.
disconnect(Conn) ->
    try odbc:disconnect(Conn) of
        ok ->
            ok;
        {error, _} ->
            ok
    catch
        _:_ ->
            ok
    end.
