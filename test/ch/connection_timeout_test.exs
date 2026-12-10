defmodule Ch.ConnectionTimeoutTest do
  use ExUnit.Case, async: true

  test "ping rejects a queued response when its receive deadline has expired" do
    address = {127, 0, 0, 1}
    {:ok, listen} = :gen_tcp.listen(0, [:binary, active: false, ip: address])
    {:ok, port} = :inet.port(listen)
    {:ok, conn} = Mint.HTTP1.connect(:http, "127.0.0.1", port, mode: :passive)
    {:ok, peer} = :gen_tcp.accept(listen, 1_000)
    :ok = :gen_tcp.send(peer, "HTTP/1.1 200 OK\r\nContent-Length: 4\r\n\r\nOk.\n")

    conn = Mint.HTTP1.put_private(conn, :timeout, 0)

    assert {:disconnect, %Mint.TransportError{reason: :timeout}, _conn} =
             Ch.Connection.ping(conn)
  end
end
