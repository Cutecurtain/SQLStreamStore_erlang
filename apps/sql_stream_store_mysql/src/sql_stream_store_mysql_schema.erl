%%%-------------------------------------------------------------------
%% @doc Installs the MySQL schema by running the copied scripts.
%%
%% `Scripts.CreateSchema` order, with no `__schema__` replacement.
%% mysql-otp enables multi-statements, and the server splits a query
%% on `;`. Procedure bodies contain `;`, so each `DROP` and each
%% `CREATE` is sent as its own query. Semicolons inside `BEGIN`/`END`
%% stay in that query. `END IF` and the other compound closers do not
%% end a `BEGIN`. `Tables.sql` has no `BEGIN`, so it splits on `;`.
%%
%% The files are not modified. No `DELIMITER` lines are added.
%% @end
%%%-------------------------------------------------------------------

-module(sql_stream_store_mysql_schema).

-export([create/1, drop_all/1, creation_script/0, script_names/0, split/1]).

-spec create(pid()) -> ok.
create(Conn) ->
    PrivDir = code:priv_dir(sql_stream_store_mysql),
    lists:foreach(
        fun(Name) ->
            Path = filename:join(PrivDir, Name ++ ".sql"),
            {ok, Sql} = file:read_file(Path),
            lists:foreach(fun(Stmt) -> exec(Conn, Stmt) end, split(Sql))
        end,
        script_names()
    ).

%% `DropAll.sql` through the same splitter, on the caller's connection.
%% The file is not patched. It does not drop every routine the schema creates.
-spec drop_all(pid()) -> ok.
drop_all(Conn) ->
    PrivDir = code:priv_dir(sql_stream_store_mysql),
    {ok, Sql} = file:read_file(filename:join(PrivDir, "DropAll.sql")),
    lists:foreach(fun(Stmt) -> exec(Conn, Stmt) end, split(Sql)).

%% `Scripts.CreateSchema`: the copied scripts in `script_names/0` order,
%% separated by a newline. No `__schema__` replacement. No connection.
-spec creation_script() -> binary().
creation_script() ->
    PrivDir = code:priv_dir(sql_stream_store_mysql),
    Parts = [read_script(PrivDir, Name) || Name <- script_names()],
    join_newlines(Parts).

read_script(PrivDir, Name) ->
    {ok, Sql} = file:read_file(filename:join(PrivDir, Name ++ ".sql")),
    Sql.

join_newlines([]) ->
    <<>>;
join_newlines([First | Rest]) ->
    lists:foldl(fun(Part, Acc) -> <<Acc/binary, "\n", Part/binary>> end, First, Rest).

%% Order matches `Scripts.CreateSchema`. `ReadObsolete` and
%% `ReadAllObsolete` are part of the schema even though the client
%% never calls them. `ReadAllObsolete` is only a DROP.
-spec script_names() -> [string()].
script_names() ->
    [
        "Tables",
        "AppendToStreamExpectedVersion",
        "AppendToStreamExpectedVersionAny",
        "AppendToStreamExpectedVersionEmptyStream",
        "AppendToStreamExpectedVersionNoStream",
        "CreateEmptyStream",
        "DeleteStream",
        "DeleteStreamMessage",
        "GetStreamMetadata",
        "ListStreams",
        "ListStreamsStartingWith",
        "ListStreamsEndingWith",
        "ReadObsolete",
        "ReadStreamForwards",
        "ReadStreamForwardsWithData",
        "ReadStreamBackwards",
        "ReadStreamBackwardsWithData",
        "ReadAllObsolete",
        "ReadAllBackwards",
        "ReadAllBackwardsWithData",
        "ReadAllForwards",
        "ReadAllForwardsWithData",
        "ReadJsonData",
        "ReadHeadPosition",
        "ReadStreamHeadPosition",
        "ReadStreamHeadVersion",
        "ReadProperties",
        "ReadStreamVersionOfMessageId",
        "Scavenge",
        "SetStreamMetadata"
    ].

%% Split one script into the queries to send. A semicolon ends a query
%% only outside strings, comments, and `BEGIN`/`END` blocks.
-spec split(binary()) -> [binary()].
split(Sql) when is_binary(Sql) ->
    lists:reverse(scan(Sql, <<>>, 0, normal, [])).

exec(Conn, Sql) ->
    case mysql:query(Conn, Sql) of
        ok ->
            ok;
        {ok, _} ->
            ok;
        {ok, _, _} ->
            ok;
        {error, Reason} ->
            error({schema, snippet(Sql), Reason})
    end.

snippet(Sql) ->
    case binary:split(Sql, <<"\n">>) of
        [Line | _] ->
            Line;
        _ ->
            Sql
    end.

scan(<<>>, Acc, _Depth, _Mode, Stmts) ->
    push(Acc, Stmts);
scan(<<$;, Rest/binary>>, Acc, 0, normal, Stmts) ->
    scan(Rest, <<>>, 0, normal, push(<<Acc/binary, $;>>, Stmts));
scan(<<$;, Rest/binary>>, Acc, Depth, normal, Stmts) ->
    scan(Rest, <<Acc/binary, $;>>, Depth, normal, Stmts);
scan(<<$', Rest/binary>>, Acc, Depth, normal, Stmts) ->
    scan(Rest, <<Acc/binary, $'>>, Depth, squote, Stmts);
scan(<<$", Rest/binary>>, Acc, Depth, normal, Stmts) ->
    scan(Rest, <<Acc/binary, $">>, Depth, dquote, Stmts);
scan(<<$`, Rest/binary>>, Acc, Depth, normal, Stmts) ->
    scan(Rest, <<Acc/binary, $`>>, Depth, bquote, Stmts);
scan(<<"/*", Rest/binary>>, Acc, Depth, normal, Stmts) ->
    scan(Rest, <<Acc/binary, "/*">>, Depth, block, Stmts);
scan(<<"--", Rest/binary>>, Acc, Depth, normal, Stmts) ->
    case line_comment(Rest) of
        true ->
            scan(Rest, <<Acc/binary, "--">>, Depth, line, Stmts);
        false ->
            scan(Rest, <<Acc/binary, "--">>, Depth, normal, Stmts)
    end;
scan(<<$#, Rest/binary>>, Acc, Depth, normal, Stmts) ->
    scan(Rest, <<Acc/binary, $#>>, Depth, line, Stmts);
scan(Rest, Acc, Depth, normal, Stmts) ->
    case take_word(Rest) of
        {Word, Rest1} ->
            scan(Rest1, <<Acc/binary, Word/binary>>, depth(Word, Rest1, Depth), normal, Stmts);
        nomatch ->
            <<C, Rest1/binary>> = Rest,
            scan(Rest1, <<Acc/binary, C>>, Depth, normal, Stmts)
    end;
scan(<<$', $', Rest/binary>>, Acc, Depth, squote, Stmts) ->
    scan(Rest, <<Acc/binary, $', $'>>, Depth, squote, Stmts);
scan(<<$\\, C, Rest/binary>>, Acc, Depth, Mode, Stmts) when Mode =:= squote; Mode =:= dquote ->
    scan(Rest, <<Acc/binary, $\\, C>>, Depth, Mode, Stmts);
scan(<<$', Rest/binary>>, Acc, Depth, squote, Stmts) ->
    scan(Rest, <<Acc/binary, $'>>, Depth, normal, Stmts);
scan(<<$", $", Rest/binary>>, Acc, Depth, dquote, Stmts) ->
    scan(Rest, <<Acc/binary, $", $">>, Depth, dquote, Stmts);
scan(<<$", Rest/binary>>, Acc, Depth, dquote, Stmts) ->
    scan(Rest, <<Acc/binary, $">>, Depth, normal, Stmts);
scan(<<$`, $`, Rest/binary>>, Acc, Depth, bquote, Stmts) ->
    scan(Rest, <<Acc/binary, $`, $`>>, Depth, bquote, Stmts);
scan(<<$`, Rest/binary>>, Acc, Depth, bquote, Stmts) ->
    scan(Rest, <<Acc/binary, $`>>, Depth, normal, Stmts);
scan(<<"*/", Rest/binary>>, Acc, Depth, block, Stmts) ->
    scan(Rest, <<Acc/binary, "*/">>, Depth, normal, Stmts);
scan(<<$\n, Rest/binary>>, Acc, Depth, line, Stmts) ->
    scan(Rest, <<Acc/binary, $\n>>, Depth, normal, Stmts);
scan(<<C, Rest/binary>>, Acc, Depth, Mode, Stmts) ->
    scan(Rest, <<Acc/binary, C>>, Depth, Mode, Stmts).

%% `--` starts a comment only when followed by whitespace or end of input.
line_comment(<<>>) ->
    true;
line_comment(<<C, _/binary>>) when C =:= $\s; C =:= $\t; C =:= $\n; C =:= $\r ->
    true;
line_comment(_) ->
    false.

%% `END IF` and the other compound closers do not end a `BEGIN`.
%% `CASE expr END)` is an expression, not a block. Only a bare `END`
%% whose next token is `;` closes a `BEGIN`.
depth(Word, Rest, Depth) ->
    case upper(Word) of
        <<"BEGIN">> ->
            Depth + 1;
        <<"END">> ->
            case next_token(Rest) of
                semicolon ->
                    max(0, Depth - 1);
                _ ->
                    Depth
            end;
        _ ->
            Depth
    end.

next_token(Bin) ->
    case skip_gap(Bin) of
        <<$;, _/binary>> ->
            semicolon;
        <<>> ->
            eof;
        _ ->
            other
    end.

skip_gap(<<>>) ->
    <<>>;
skip_gap(<<C, Rest/binary>>) when C =:= $\s; C =:= $\t; C =:= $\n; C =:= $\r ->
    skip_gap(Rest);
skip_gap(<<"/*", Rest/binary>>) ->
    skip_gap(skip_block(Rest));
skip_gap(<<"--", Rest/binary>>) ->
    case line_comment(Rest) of
        true ->
            skip_gap(skip_line(Rest));
        false ->
            <<"--", Rest/binary>>
    end;
skip_gap(<<$#, Rest/binary>>) ->
    skip_gap(skip_line(Rest));
skip_gap(Bin) ->
    Bin.

skip_block(<<"*/", Rest/binary>>) ->
    Rest;
skip_block(<<_, Rest/binary>>) ->
    skip_block(Rest);
skip_block(<<>>) ->
    <<>>.

skip_line(<<$\n, Rest/binary>>) ->
    Rest;
skip_line(<<_, Rest/binary>>) ->
    skip_line(Rest);
skip_line(<<>>) ->
    <<>>.

take_word(Bin) ->
    case Bin of
        <<C, _/binary>> when C >= $A, C =< $Z; C >= $a, C =< $z; C =:= $_ ->
            take_word(Bin, <<>>);
        _ ->
            nomatch
    end.

take_word(<<C, Rest/binary>>, Acc) when
    C >= $A, C =< $Z; C >= $a, C =< $z; C >= $0, C =< $9; C =:= $_; C =:= $$
->
    take_word(Rest, <<Acc/binary, C>>);
take_word(Rest, Acc) ->
    {Acc, Rest}.

upper(Word) ->
    string:uppercase(Word).

push(Acc, Stmts) ->
    case string:trim(Acc) of
        <<>> ->
            Stmts;
        <<";">> ->
            Stmts;
        Trimmed ->
            [Trimmed | Stmts]
    end.
