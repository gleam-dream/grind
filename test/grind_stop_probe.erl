-module(grind_stop_probe).
-export([supervisor_of/1, suspend/1, resume/1, was_told_to_shut_down/1]).

%% The supervisor that started `Pid`, from the ancestors `proc_lib` records.
supervisor_of(Pid) ->
    {dictionary, Dictionary} = process_info(Pid, dictionary),
    {_, [Supervisor | _]} = lists:keyfind('$ancestors', 1, Dictionary),
    Supervisor.

suspend(Pid) ->
    true = erlang:suspend_process(Pid),
    nil.

resume(Pid) ->
    true = erlang:resume_process(Pid),
    nil.

%% Whether a suspended supervisor has an unread request from its own
%% supervisor to shut down.
was_told_to_shut_down(Pid) ->
    {messages, Messages} = process_info(Pid, messages),
    lists:any(
        fun
            ({'EXIT', _, shutdown}) -> true;
            (_) -> false
        end,
        Messages
    ).
