%% Sends bytes through a `grind_fault_proxy` that replaces a pattern.
-module(grind_fault_proxy_probe).

-export([replaced/3]).

%% replaced(Pattern, With, Chunks) -> {Received, Held}
%%   What the server behind the proxy received, and what the proxy held after each
%%   chunk. The next chunk is sent after that, so the proxy reads each one alone.
replaced(Pattern, With, Chunks) ->
    Options = [binary, {packet, raw}, {active, false}, {nodelay, true}],
    {ok, Listener} = gen_tcp:listen(0, [{ip, {127, 0, 0, 1}} | Options]),
    {ok, ServerPort} = inet:port(Listener),
    {ok, {Proxy, Port}} = grind_fault_proxy:start(<<"127.0.0.1">>, ServerPort),
    Tag = make_ref(),
    try
        grind_fault_proxy:arm(Proxy, {armed, {on_sql, Pattern}, {replace, With}}, {subject, self(), Tag}),
        {ok, Client} = gen_tcp:connect({127, 0, 0, 1}, Port, Options),
        {ok, Server} = gen_tcp:accept(Listener, 2000),
        Held = lists:map(fun(Chunk) ->
            ok = gen_tcp:send(Client, Chunk),
            receive {Tag, {relayed, Bytes}} -> Bytes after 2000 -> error(not_relayed) end
        end, Chunks),
        {ok, Received} = gen_tcp:recv(Server, iolist_size(Chunks), 2000),
        {Received, Held}
    after
        grind_fault_proxy:stop(Proxy),
        gen_tcp:close(Listener)
    end.
