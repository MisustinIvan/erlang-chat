-module(chat).
-export([start/1]).

start(Port) ->
    case gen_tcp:listen(Port, [binary, {packet, 0}, {reuseaddr, true}, {active, false}]) of
        {ok, LSock} -> 
            io:format("Listening on port ~p~n", [Port]),
            ManagerPID = spawn(fun() -> manager([]) end),
            spawn(fun() -> accept(LSock, ManagerPID) end),
            {ok, ManagerPID};
        {error, Reason} ->
            io:format("Could not bind to port ~p, error: ~p~n", [Port, Reason])
    end.

accept(LSock, ManagerPID) ->
    case gen_tcp:accept(LSock) of
        {ok, Socket} ->
            spawn(fun() -> handler(join, Socket, ManagerPID) end),
            accept(LSock, ManagerPID);
        {error, Reason} ->
            io:format("Accept failed: ~p~n", [Reason]),
            accept(LSock, ManagerPID)
    end.

manager(Clients) ->
    receive
        {join, Name, HandlerPID, Socket} ->
            manager([{Name, HandlerPID, Socket} | Clients]);

        {leave, HandlerPID} ->
            manager(lists:filter(fun({_, Pid, _}) -> Pid =/= HandlerPID end, Clients));

        {message, HandlerPID, Packet} ->
            case lists:keyfind(HandlerPID, 2, Clients) of
                {SenderName, _, _} ->
                    BinName = list_to_binary(SenderName),
                    Message = <<BinName/binary, ": ", Packet/binary>>,
                    lists:foreach(
                        fun({Name, Pid, Socket}) -> 
                            if Pid =/= HandlerPID ->
                                case gen_tcp:send(Socket, Message) of
                                    ok -> ok;
                                    {error, Reason} -> io:format("Failed to send to client: ~p(~p)~n", [Reason, Name])
                                end;
                                true -> ok
                            end
                        end,
                        Clients),
                    manager(Clients)
            end
        end.

handler(join, Socket, ManagerPID) ->
    io:format("Client connected, trying to register: ~p~n", [self()]),
    case gen_tcp:send(Socket, <<"Welcome to the chat!\nEnter your name: ">>) of
        ok ->
            case gen_tcp:recv(Socket, 0) of
                {ok, Packet} ->
                    NameBin = Packet,
                    NameStr = binary_to_list(NameBin),
                    Name = string:trim(NameStr, trailing),
                    case name of
                        [] ->
                            gen_tcp:send(Socket, <<"Name cannot be empty\n">>),
                            gen_tcp:close(Socket);
                        _ ->
                            ManagerPID ! {join, Name, self(), Socket},
                            io:format("Client ~p(~p) registered\n", [Name, self()]),
                            handler(recv, Socket, ManagerPID)
                    end;
                {error, closed} -> 
                    io:format("Client disconnected before registration ~p~n", [self()]),
                    gen_tcp:close(Socket);
                {error, Reason} -> 
                    io:format("Could not register client: ~p~n", [Reason]),
                    gen_tcp:close(Socket)
            end;
        {error, Reason} ->
            io:format("Failed to send to client: ~p~n", [Reason]),
            gen_tcp:close(Socket),
            ManagerPID ! {leave, self()}
    end;

handler(recv, Socket, ManagerPID) ->
    case gen_tcp:recv(Socket, 0) of
        {ok, Packet} ->
            case Packet of
                <<"/quit\r\n">> ->
                    io:format("Client ~p left ~n", [self()]),
                    gen_tcp:close(Socket),
                    ManagerPID ! {leave, self()};
                _ ->
                    ManagerPID ! {message, self(), Packet},
                    handler(recv, Socket, ManagerPID)
            end;
        {error, closed} ->
            io:format("Client disconnected: ~p~n", [self()]),
            ManagerPID ! {leave, self()},
            gen_tcp:close(Socket);
        {error, Reason} ->
            io:format("Receive failed: ~p~n", [Reason]),
            gen_tcp:close(Socket),
            ManagerPID ! {leave, self()}
    end.
