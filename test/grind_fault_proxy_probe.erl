%% Sends bytes through a `grind_fault_proxy` that replaces a pattern, and gives
%% back what the server behind it received.
-module(grind_fault_proxy_probe).

-export([replaced/3]).

%% replaced(Pattern, With, Chunks) -> Binary
%%   Each chunk is sent alone, so the proxy reads it alone.
replaced(Pattern, With, Chunks) ->
    Options = [binary, {packet, raw}, {active, false}, {nodelay, true}],
    {ok, Listener} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}} | Options]),
    {ok, ServerPort} = inet:port(Listener),
    {ok, {Proxy, Port}} = grind_fault_proxy:start(<<"127.0.0.1">>, ServerPort),
    try
        grind_fault_proxy:arm(Proxy, {armed, {on_sql, Pattern}, {replace, With}}, undefined),
        {ok, Client} = gen_tcp:connect({127, 0, 0, 1}, Port, Options),
        {ok, Server} = gen_tcp:accept(Listener, 2000),
        lists:foreach(fun(Chunk) ->
            ok = gen_tcp:send(Client, Chunk),
            timer:sleep(50)
        end, Chunks),
        {ok, Received} = gen_tcp:recv(Server, iolist_size(Chunks), 2000),
        Received
    after
        grind_fault_proxy:stop(Proxy),
        gen_tcp:close(Listener)
    end.
