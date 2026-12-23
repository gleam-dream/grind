%% What one function does in the calling process: the SQL it sends and the
%% processes it starts.
-module(grind_trace).

-export([statements_and_spawns/1]).

%% Returns {Result, Statements, Spawned}. A separate process collects the
%% trace, because a process cannot trace itself. Statements a spawned process
%% sends are not included.
statements_and_spawns(Run) ->
    Caller = self(),
    Collector = spawn_link(fun() -> collect([], 0) end),
    {module, pgo_handler} = code:ensure_loaded(pgo_handler),
    1 = erlang:trace(Caller, true, [call, procs, {tracer, Collector}]),
    _ = erlang:trace_pattern({pgo_handler, extended_query, '_'}, true, []),
    Result = try Run()
             after
                 erlang:trace(Caller, false, [call, procs]),
                 erlang:trace_pattern({pgo_handler, extended_query, '_'}, false, [])
             end,
    Delivered = erlang:trace_delivered(Caller),
    receive {trace_delivered, Caller, Delivered} -> ok end,
    Collector ! {report, Caller},
    receive {Collector, Statements, Spawned} -> {Result, Statements, Spawned} end.

collect(Statements, Spawned) ->
    receive
        {trace, _, call, {pgo_handler, extended_query, [_Conn, Sql | _]}} ->
            collect([iolist_to_binary(Sql) | Statements], Spawned);
        {trace, _, spawn, _, _} ->
            collect(Statements, Spawned + 1);
        {trace, _, _, _} ->
            collect(Statements, Spawned);
        {report, To} ->
            To ! {self(), lists:reverse(Statements), Spawned}
    end.
