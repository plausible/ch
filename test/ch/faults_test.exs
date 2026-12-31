defmodule Ch.FaultsTest do
  use ExUnit.Case, async: true
  import Ch.Test, only: [intercept_packets: 1]
  import ExUnit.CaptureLog
  alias Ch.Result

  @socket_opts [:binary, {:active, true}, {:packet, :raw}]

  setup ctx do
    {:ok, listen} = :gen_tcp.listen(0, @socket_opts)
    {:ok, port} = :inet.port(listen)

    pool =
      start_supervised!(
        {Ch,
         port: port,
         database: Ch.Test.database(),
         pool_size: 1,
         worker_idle_timeout: Map.get(ctx, :worker_idle_timeout, 60_000)}
      )

    {:ok, pool: pool, listen: listen, port: port}
  end

  test "connects on demand and recovers when the server becomes reachable", ctx do
    assert {:error, :timeout} = :gen_tcp.accept(ctx.listen, 50)
    :ok = :gen_tcp.close(ctx.listen)
    assert {:error, %Mint.TransportError{reason: reason}} = Ch.query(ctx.pool, "SELECT 1")
    assert reason in [:econnrefused, :closed]

    {:ok, listen} = :gen_tcp.listen(ctx.port, @socket_opts)
    successful_query(%{ctx | listen: listen})
  end

  @tag worker_idle_timeout: 100
  test "closes idle connections without sending a ping", ctx do
    socket = successful_query(ctx)
    assert_receive {:tcp_closed, ^socket}, 2_000
    refute_received {:tcp, ^socket, _}
    successful_query(ctx)
  end

  test "replaces a socket closed by the server before sending another query", ctx do
    stale = successful_query(ctx)
    :ok = :gen_tcp.shutdown(stale, :write)
    # Give the loopback FIN time to arrive while keeping the read side open.
    Process.sleep(50)

    successful_query(ctx)
    assert_receive {:tcp_closed, ^stale}, 1_000
    refute_received {:tcp, ^stale, _}
  end

  test "reconnects after a Connection: close response", ctx do
    successful_query(ctx, "Connection: close\r\n")
    successful_query(ctx)
  end

  test "warns when the same connection reports a different server name", ctx do
    socket = successful_query(ctx, "X-ClickHouse-Server-Display-Name: first\r\n")

    log =
      capture_log(fn ->
        query = Task.async(fn -> Ch.query!(ctx.pool, "SELECT 1") end)
        _request = intercept_packets(socket)
        reply(socket, "X-ClickHouse-Server-Display-Name: second\r\n")
        assert %Result{rows: [[1]]} = Task.await(query)
      end)

    assert log =~ ~s(Server mismatch detected. Expected "first" but got "second"!)
  end

  test "the query timeout also bounds a stalled upload", ctx do
    body = List.duplicate(:binary.copy("x", 65_536), 512)
    query = Task.async(fn -> Ch.query(ctx.pool, body, %{}, timeout: 400) end)
    {:ok, socket} = :gen_tcp.accept(ctx.listen, 2_000)
    :ok = :inet.setopts(socket, active: false)
    assert {:error, %Mint.TransportError{reason: :timeout}} = Task.await(query, 2_000)
    :ok = :gen_tcp.close(socket)
    successful_query(ctx)
  end

  test "checkout timeout leaves the in-flight request alone", ctx do
    query = Task.async(fn -> Ch.query!(ctx.pool, "SELECT 1") end)
    socket = accept_request(ctx)

    assert {:error, %Mint.TransportError{reason: :timeout}} =
             Ch.query(ctx.pool, "SELECT 2", %{}, timeout: 50)

    reply(socket, "")
    assert %Result{rows: [[1]]} = Task.await(query)
    refute_received {:tcp, ^socket, _}
  end

  test "closes a new socket when the caller dies before checkin", ctx do
    query = Task.async(fn -> Ch.query!(ctx.pool, "SELECT 1") end)
    socket = accept_request(ctx)
    Task.shutdown(query, :brutal_kill)
    assert_receive {:tcp_closed, ^socket}, 1_000
    successful_query(ctx)
  end

  describe "query" do
    test "collects response trailers in headers", ctx do
      query = Task.async(fn -> Ch.query(ctx.pool, "SELECT 1", %{}, format: "RowBinary") end)
      socket = accept_request(ctx)
      send_chunked(socket, "RowBinary", <<1, 2>>)

      assert {:ok, %Result{data: data, headers: headers}} = Task.await(query)
      assert [[1], [2]] = Ch.RowBinary.decode_rows(IO.iodata_to_binary(data), ["UInt8"])
      assert {"x-clickhouse-format", "RowBinary"} in headers
      assert {"x-proxy-id", "test-proxy"} in headers
    end

    test "preserves HTTP error metadata from a proxy", ctx do
      query = Task.async(fn -> Ch.query(ctx.pool, "SELECT 1") end)
      socket = accept_request(ctx)
      body = "Too many requests"

      :ok =
        :gen_tcp.send(socket, [
          "HTTP/1.1 429 Too Many Requests\r\n",
          "Retry-After: 30\r\n",
          "Transfer-Encoding: chunked\r\n",
          "Trailer: X-Proxy-Id\r\n\r\n",
          "#{Integer.to_string(byte_size(body), 16)}\r\n",
          body,
          "\r\n0\r\nX-Proxy-Id: test-proxy\r\n\r\n"
        ])

      assert {:error, %Ch.Error{status: 429, headers: headers, code: nil, message: ^body} = error} =
               Task.await(query)

      assert Ch.Error.query_id(error) == nil
      assert {"retry-after", "30"} in headers
      assert {"x-proxy-id", "test-proxy"} in headers
    end

    test "preserves ClickHouse error metadata without the exception code header", ctx do
      query =
        Task.async(fn ->
          assert_raise Ch.Error, fn ->
            Ch.query!(ctx.pool, "select ")
          end
        end)

      socket = accept_request(ctx)
      body = "Code: 62. DB::Exception: Syntax error: failed at position 8"

      :ok =
        :gen_tcp.send(socket, [
          "HTTP/1.1 400 Bad Request\r\n",
          "X-ClickHouse-Query-Id: query-1\r\n",
          "Content-Length: #{byte_size(body)}\r\n\r\n",
          body
        ])

      assert %Ch.Error{status: 400, headers: headers, code: nil, message: ^body} =
               error =
               Task.await(query)

      assert Ch.Error.query_id(error) == "query-1"
      assert {"x-clickhouse-query-id", "query-1"} in headers
    end

    test "decodes rows arriving with the header after 100 Continue", ctx do
      query = Task.async(fn -> Ch.query!(ctx.pool, "SELECT 1") end)
      socket = accept_request(ctx)
      header = Ch.RowBinary.encode_names_and_types(["n"], ["UInt8"])
      send_chunked(socket, "RowBinaryWithNamesAndTypes", [header, <<1, 2>>])
      assert %Result{columns: ["n"], types: ["UInt8"], rows: [[1], [2]]} = Task.await(query)
    end

    test "keeps raw bytes through interim responses and trailers", ctx do
      query = Task.async(fn -> Ch.query!(ctx.pool, "SELECT 1", %{}, decode: false) end)
      socket = accept_request(ctx)
      send_chunked(socket, "RowBinary", <<1, 2>>)
      assert %Result{data: data, headers: headers} = Task.await(query)
      assert IO.iodata_to_binary(data) == <<1, 2>>
      assert {"x-proxy-id", "test-proxy"} in headers
    end

    test "applies one timeout across reads and replaces the timed out connection", ctx do
      query = Task.async(fn -> Ch.query(ctx.pool, "SELECT 1", %{}, timeout: 800) end)
      socket = accept_request(ctx)
      :ok = :gen_tcp.send(socket, "H")
      refute_receive {:tcp_closed, ^socket}, 500
      :ok = :gen_tcp.send(socket, "T")

      # The first read used part of the timeout. The second read only gets the rest.
      assert_receive {:tcp_closed, ^socket}, 550
      assert {:error, %Mint.TransportError{reason: :timeout}} = Task.await(query)
      successful_query(ctx)
    end

    test "never returns a partial close-delimited response on timeout", ctx do
      query =
        Task.async(fn -> Ch.query(ctx.pool, "SELECT 1", %{}, timeout: 500, decode: false) end)

      socket = accept_request(ctx)
      :ok = :gen_tcp.send(socket, "HTTP/1.1 200 OK\r\nConnection: close\r\n\r\npartial")

      assert {:error, %Mint.TransportError{reason: :timeout}} = Task.await(query)
    end

    test "returns a transport error on a closed response and reconnects", ctx do
      query = Task.async(fn -> Ch.query(ctx.pool, "SELECT 1") end)
      socket = accept_request(ctx)
      :ok = :gen_tcp.send(socket, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n1")
      :ok = :gen_tcp.close(socket)

      assert {:error, %Mint.TransportError{reason: :closed}} = Task.await(query)
      successful_query(ctx)
    end
  end

  describe "lost INSERT acknowledgements" do
    setup do
      table = "insert_retry_#{System.unique_integer([:positive])}"
      Ch.Test.query("CREATE TABLE #{table}(n UInt8) ENGINE Memory")
      on_exit(fn -> Ch.Test.query("DROP TABLE IF EXISTS #{table}") end)
      {:ok, table: table}
    end

    test "does not replay an ordinary INSERT", ctx do
      assert_lost_acknowledgement(ctx, "INSERT INTO #{ctx.table} VALUES (42)")
    end

    test "does not replay a RowBinary INSERT sent as iodata", ctx do
      chunks = [
        "INSERT INTO #{ctx.table} FORMAT RowBinary\n",
        Ch.RowBinary.encode_row([42], ["UInt8"])
      ]

      assert_lost_acknowledgement(ctx, chunks)
    end
  end

  defp accept_request(ctx) do
    {:ok, socket} = :gen_tcp.accept(ctx.listen, 5_000)
    _request = intercept_packets(socket)
    socket
  end

  defp successful_query(ctx, headers \\ "") do
    query = Task.async(fn -> Ch.query!(ctx.pool, "SELECT 1") end)
    socket = accept_request(ctx)
    reply(socket, headers)
    assert %Result{rows: [[1]]} = Task.await(query)
    socket
  end

  defp reply(socket, headers) do
    body = [Ch.RowBinary.encode_names_and_types(["n"], ["UInt8"]), <<1>>]

    :ok =
      :gen_tcp.send(socket, [
        "HTTP/1.1 200 OK\r\n",
        headers,
        "X-ClickHouse-Format: RowBinaryWithNamesAndTypes\r\n",
        "Content-Length: #{IO.iodata_length(body)}\r\n\r\n",
        body
      ])
  end

  defp send_chunked(socket, format, body) do
    :ok =
      :gen_tcp.send(socket, [
        "HTTP/1.1 100 Continue\r\n\r\n",
        "HTTP/1.1 200 OK\r\n",
        "X-ClickHouse-Format: #{format}\r\n",
        "Transfer-Encoding: chunked\r\n",
        "Trailer: X-Proxy-Id\r\n\r\n",
        Integer.to_string(IO.iodata_length(body), 16),
        "\r\n",
        body,
        "\r\n0\r\nX-Proxy-Id: test-proxy\r\n\r\n"
      ])
  end

  defp assert_lost_acknowledgement(ctx, statement) do
    {:ok, clickhouse} = :gen_tcp.connect({127, 0, 0, 1}, 8123, @socket_opts)

    task =
      Task.async(fn ->
        assert_raise Mint.TransportError, fn -> Ch.query!(ctx.pool, statement) end
      end)

    {:ok, socket} = :gen_tcp.accept(ctx.listen, 5_000)
    :ok = :gen_tcp.send(clickhouse, intercept_packets(socket))

    # ClickHouse committed the INSERT, but its successful response never reaches Ch.
    assert intercept_packets(clickhouse) =~ "HTTP/1.1 200"
    assert Ch.Test.query("SELECT count(*) FROM #{ctx.table}").rows == [[1]]
    :ok = :gen_tcp.close(socket)

    assert %Mint.TransportError{reason: :closed} = Task.await(task)
    assert Ch.Test.query("SELECT count(*) FROM #{ctx.table}").rows == [[1]]
  end
end
