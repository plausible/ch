defmodule Ch.FaultsTest do
  alias Ch.Result
  use ExUnit.Case, parameterize: [%{query_options: []}, %{query_options: [multipart: true]}]
  import Ch.Test, only: [intercept_packets: 1]

  defp capture_async_log(f) do
    ExUnit.CaptureLog.capture_log([async: true], f)
  end

  @socket_opts [:binary, {:active, true}, {:packet, :raw}]
  @receive_timeout 800

  setup do
    # this setup makes the test act as MITM for clickhouse and ch's http conn (mint)
    # allowing the test to intercept, slow down, and modify packets to cause failures
    {:ok, clickhouse} = :gen_tcp.connect({127, 0, 0, 1}, 8123, @socket_opts)
    {:ok, listen} = :gen_tcp.listen(0, @socket_opts)
    {:ok, port} = :inet.port(listen)
    {:ok, clickhouse: clickhouse, listen: listen, port: port}
  end

  setup ctx do
    {:ok, query_options: ctx[:query_options] || []}
  end

  describe "connect/1" do
    test "reconnects to eventually reachable server", ctx do
      %{listen: listen, port: port, clickhouse: clickhouse, query_options: query_options} = ctx

      # make the server unreachable
      :ok = :gen_tcp.close(listen)
      test = self()

      {:ok, conn} = Ch.start_link(port: port, queue_interval: 100, backoff_min: 0)

      log =
        capture_async_log(fn ->
          assert {:error, %DBConnection.ConnectionError{reason: :queue_timeout}} =
                   Ch.query(conn, "select 1 + 1", [], query_options)

          # make the server reachable
          {:ok, listen} = :gen_tcp.listen(port, @socket_opts)
          {:ok, mint} = :gen_tcp.accept(listen)

          # handshake
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

          spawn_link(fn ->
            assert {:ok, %{num_rows: 1, rows: [[2]]}} =
                     Ch.query(conn, "select 1 + 1", [], query_options)

            send(test, :done)
          end)

          # select 1 + 1
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

          assert_receive :done
          refute_receive _anything
        end)

      assert log =~ "failed to connect: ** (Mint.TransportError) connection refused"
    end
  end

  describe "connect/1 handshake" do
    test "reconnects when the response exceeds the timeout across reads", %{
      port: port,
      listen: listen,
      clickhouse: clickhouse
    } do
      log =
        capture_async_log(fn ->
          Ch.start_link(port: port, timeout: @receive_timeout, backoff_min: 0)

          # connect
          {:ok, mint} = :gen_tcp.accept(listen)

          # failed handshake
          handshake = intercept_packets(mint)
          assert handshake =~ "select 1, version()"
          :ok = :gen_tcp.send(clickhouse, handshake)
          assert_times_out_across_reads(mint, intercept_packets(clickhouse))

          # reconnect
          {:ok, mint} = :gen_tcp.accept(listen)

          # handshake
          handshake = intercept_packets(mint)
          assert handshake =~ "select 1, version()"
          :ok = :gen_tcp.send(clickhouse, handshake)
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))
        end)

      assert log =~ "failed to connect: ** (Mint.TransportError) timeout"
    end

    test "reconnects after closed", %{port: port, listen: listen, clickhouse: clickhouse} do
      log =
        capture_async_log(fn ->
          Ch.start_link(port: port, backoff_min: 0)

          # connect
          {:ok, mint} = :gen_tcp.accept(listen)

          # failed handshake
          handshake = intercept_packets(mint)
          assert handshake =~ "select 1, version()"
          :ok = :gen_tcp.send(clickhouse, handshake)
          :ok = :gen_tcp.send(mint, first_byte(intercept_packets(clickhouse)))
          :gen_tcp.close(mint)

          # reconnect
          {:ok, mint} = :gen_tcp.accept(listen)

          # handshake
          handshake = intercept_packets(mint)
          assert handshake =~ "select 1, version()"
          :ok = :gen_tcp.send(clickhouse, handshake)
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))
        end)

      assert log =~ "failed to connect: ** (Mint.TransportError) socket closed"
    end

    test "reconnects after unexpected status code", ctx do
      %{port: port, listen: listen, clickhouse: clickhouse} = ctx

      log =
        capture_async_log(fn ->
          Ch.start_link(port: port, backoff_min: 0)

          # connect
          {:ok, mint1} = :gen_tcp.accept(listen)

          # failed handshake
          handshake = intercept_packets(mint1)
          assert handshake =~ "select 1, version()"
          altered_handshake = String.replace(handshake, "select 1", "select x")
          :ok = :gen_tcp.send(clickhouse, altered_handshake)
          :ok = :gen_tcp.send(mint1, intercept_packets(clickhouse))

          # reconnect
          {:ok, mint2} = :gen_tcp.accept(listen)

          # handshake
          handshake = intercept_packets(mint2)
          assert handshake =~ "select 1, version()"
          :ok = :gen_tcp.send(clickhouse, handshake)
          :ok = :gen_tcp.send(mint2, intercept_packets(clickhouse))

          # no socket leak
          refute Port.info(mint1)
          assert Port.info(mint2)
        end)

      assert log =~ "UNKNOWN_IDENTIFIER"
    end

    test "reconnects after incorrect query result", ctx do
      %{port: port, listen: listen, clickhouse: clickhouse} = ctx

      log =
        capture_async_log(fn ->
          Ch.start_link(port: port, backoff_min: 0)

          # connect
          {:ok, mint1} = :gen_tcp.accept(listen)

          # failed handshake
          handshake = intercept_packets(mint1)
          assert handshake =~ "select 1, version()"

          altered_handshake =
            String.replace(handshake, "select 1, version()", "select 2, version()")

          :ok = :gen_tcp.send(clickhouse, altered_handshake)
          :ok = :gen_tcp.send(mint1, intercept_packets(clickhouse))

          # reconnect
          {:ok, mint2} = :gen_tcp.accept(listen)

          # handshake
          handshake = intercept_packets(mint2)
          assert handshake =~ "select 1, version()"
          :ok = :gen_tcp.send(clickhouse, handshake)
          :ok = :gen_tcp.send(mint2, intercept_packets(clickhouse))

          # no socket leak
          refute Port.info(mint1)
          assert Port.info(mint2)
        end)

      assert log =~ "failed to connect: ** (Ch.Error) unexpected result for 'select 1, version()'"
    end
  end

  describe "ping/1" do
    test "reconnects when the response exceeds the timeout across reads", %{
      port: port,
      listen: listen,
      clickhouse: clickhouse
    } do
      log =
        capture_async_log(fn ->
          Ch.start_link(port: port, timeout: @receive_timeout, idle_interval: 20)

          # connect
          {:ok, mint} = :gen_tcp.accept(listen)

          # handshake
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

          # failed ping
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          assert_times_out_across_reads(mint, intercept_packets(clickhouse))

          # reconnect
          {:ok, mint} = :gen_tcp.accept(listen)

          # handshake
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

          # ping
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))
        end)

      assert log =~ "disconnected: ** (Mint.TransportError) timeout"
    end

    test "reconnects after close", %{port: port, listen: listen, clickhouse: clickhouse} do
      log =
        capture_async_log(fn ->
          Ch.start_link(port: port, idle_interval: 40)

          # connect
          {:ok, mint} = :gen_tcp.accept(listen)

          # handshake
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

          # failed ping
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, first_byte(intercept_packets(clickhouse)))
          :ok = :gen_tcp.close(mint)

          # reconnect
          {:ok, mint} = :gen_tcp.accept(listen)

          # handshake
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

          # ping
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))
        end)

      assert log =~ "disconnected: ** (Mint.TransportError) socket closed"
    end
  end

  describe "query" do
    test "collects response trailers in headers", ctx do
      %{port: port, listen: listen, clickhouse: clickhouse, query_options: query_options} = ctx
      {:ok, conn} = Ch.start_link(port: port)
      {:ok, mint} = :gen_tcp.accept(listen)

      # handshake
      :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
      :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

      query =
        Task.async(fn ->
          Ch.query(conn, "select toUInt8(1)", [], [types: ["UInt8"]] ++ query_options)
        end)

      _request = intercept_packets(mint)

      :ok =
        :gen_tcp.send(mint, [
          "HTTP/1.1 200 OK\r\n",
          "X-ClickHouse-Format: RowBinary\r\n",
          "Transfer-Encoding: chunked\r\n",
          "Trailer: X-Proxy-Id\r\n\r\n",
          "1\r\n",
          <<1>>,
          "\r\n1\r\n",
          <<2>>,
          "\r\n0\r\nX-Proxy-Id: test-proxy\r\n\r\n"
        ])

      assert {:ok, %Result{rows: [[1], [2]], headers: headers}} = Task.await(query)
      assert {"x-clickhouse-format", "RowBinary"} in headers
      assert {"x-proxy-id", "test-proxy"} in headers
    end

    test "preserves HTTP error metadata from a proxy", ctx do
      %{port: port, listen: listen, clickhouse: clickhouse, query_options: query_options} = ctx
      {:ok, conn} = Ch.start_link(port: port)
      {:ok, mint} = :gen_tcp.accept(listen)

      # handshake
      :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
      :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

      query = Task.async(fn -> Ch.query(conn, "select 1", [], query_options) end)
      _request = intercept_packets(mint)

      body = "Too many requests"

      :ok =
        :gen_tcp.send(mint, [
          "HTTP/1.1 429 Too Many Requests\r\n",
          "Retry-After: 30\r\n",
          "Transfer-Encoding: chunked\r\n",
          "Trailer: X-Proxy-Id\r\n\r\n",
          "#{Integer.to_string(byte_size(body), 16)}\r\n",
          body,
          "\r\n0\r\nX-Proxy-Id: test-proxy\r\n\r\n"
        ])

      assert {:error,
              %Ch.Error{
                status: 429,
                headers: headers,
                code: nil,
                message: ^body
              } = error} = Task.await(query)

      assert Ch.Error.query_id(error) == nil
      assert {"retry-after", "30"} in headers
      assert {"x-proxy-id", "test-proxy"} in headers
    end

    test "returns a query error when the checkout times out during a response", %{
      port: port,
      listen: listen,
      clickhouse: clickhouse,
      query_options: query_options
    } do
      log =
        capture_async_log(fn ->
          conn = start_supervised!({Ch, port: port})
          {:ok, mint} = :gen_tcp.accept(listen, 5_000)

          # handshake
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

          select =
            Task.async(fn ->
              Ch.query(conn, "select 1 + 1", [], [timeout: 500] ++ query_options)
            end)

          # Forward only the beginning of the query response.
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, first_byte(intercept_packets(clickhouse)))

          assert {:error, %Mint.TransportError{reason: :closed}} = Task.await(select)
          assert_receive {:tcp_closed, ^mint}
        end)

      assert log =~ "it queued and checked out the connection for longer than"
    end

    test "uses the checkout timeout for queries on a checked-out connection", ctx do
      %{port: port, listen: listen, clickhouse: clickhouse, query_options: query_options} = ctx
      timeout = 250
      conn = start_supervised!({Ch, port: port, timeout: timeout})
      {:ok, mint} = :gen_tcp.accept(listen, 5_000)
      opts = [timeout: timeout] ++ query_options

      # handshake
      :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
      :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

      select =
        Task.async(fn ->
          DBConnection.run(
            conn,
            fn conn -> Ch.query(conn, "select 1 + 1", [], opts) end,
            timeout: 5_000
          )
        end)

      :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
      response = intercept_packets(clickhouse)

      # Hold the response past the timeout Ecto would pass to the query.
      refute_receive {:tcp_closed, ^mint}, 500
      :ok = :gen_tcp.send(mint, response)

      assert {:ok, %Result{rows: [[2]]}} = Task.await(select)
    end

    test "returns a query error after a closed response", ctx do
      %{port: port, listen: listen, clickhouse: clickhouse, query_options: query_options} = ctx

      capture_async_log(fn ->
        {:ok, conn} = Ch.start_link(port: port)

        # connect
        {:ok, mint} = :gen_tcp.accept(listen)

        # handshake
        :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
        :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

        select =
          Task.async(fn ->
            Ch.query(conn, "select 1 + 1", [], query_options)
          end)

        # failed select 1 + 1
        :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
        :ok = :gen_tcp.send(mint, first_byte(intercept_packets(clickhouse)))
        :ok = :gen_tcp.close(mint)

        assert {:error, %Mint.TransportError{reason: :closed}} = Task.await(select)
      end)
    end

    test "reconnects when the socket closes before a query", ctx do
      %{port: port, listen: listen, clickhouse: clickhouse, query_options: query_options} = ctx
      conn = start_supervised!({Ch, port: port, idle_interval: 60_000})
      {:ok, stale} = :gen_tcp.accept(listen, 5_000)

      :ok = :gen_tcp.send(clickhouse, intercept_packets(stale))
      :ok = :gen_tcp.send(stale, intercept_packets(clickhouse))
      :ok = DBConnection.run(conn, fn _conn -> :ok end)

      :ok = :gen_tcp.shutdown(stale, :write)
      # Give the loopback FIN time to arrive while keeping the read side open.
      Process.sleep(50)

      log =
        capture_async_log(fn ->
          select = Task.async(fn -> Ch.query(conn, "select 1 + 1", [], query_options) end)
          assert_receive {:tcp_closed, ^stale}, 5_000
          refute_received {:tcp, ^stale, _bytes}
          {:ok, fresh} = :gen_tcp.accept(listen, 5_000)

          # Handshake on the replacement socket.
          :ok = :gen_tcp.send(clickhouse, intercept_packets(fresh))
          :ok = :gen_tcp.send(fresh, intercept_packets(clickhouse))

          # Forward the query and its response.
          :ok = :gen_tcp.send(clickhouse, intercept_packets(fresh))
          :ok = :gen_tcp.send(fresh, intercept_packets(clickhouse))

          assert {:ok, %Ch.Result{rows: [[2]]}} = Task.await(select)
        end)

      assert log =~ "disconnected: ** (Mint.TransportError) socket closed"
    end

    test "reconnects after Connection: close response from server", ctx do
      %{port: port, listen: listen, clickhouse: clickhouse, query_options: query_options} = ctx

      log =
        capture_async_log(fn ->
          {:ok, conn} = Ch.start_link(port: port)

          # connect
          {:ok, mint} = :gen_tcp.accept(listen)

          # handshake
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

          select =
            Task.async(fn ->
              Ch.query(conn, "select 1 + 1", [], query_options)
            end)

          # first select 1 + 1
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))

          response =
            String.replace(
              intercept_packets(clickhouse),
              "Connection: Keep-Alive",
              "Connection: Close"
            )

          assert response =~ "Connection: Close"

          :ok = :gen_tcp.send(mint, response)
          :ok = :gen_tcp.close(mint)

          assert {:ok, %Ch.Result{rows: [[2]]}} = Task.await(select)

          # reconnect
          {:ok, mint} = :gen_tcp.accept(listen)

          # handshake
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

          select =
            Task.async(fn ->
              Ch.query(conn, "select 2 + 2", [], query_options)
            end)

          # select 2 + 2
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

          assert {:ok, %Ch.Result{rows: [[4]]}} = Task.await(select)
        end)

      assert log =~ "disconnected: ** (Mint.HTTPError) the connection is closed"
    end

    # TODO non-chunked request

    test "reconnects after closed before streaming request", ctx do
      %{port: port, listen: listen, clickhouse: clickhouse, query_options: query_options} = ctx

      test = self()
      rows = [[1, 2], [3, 4]]

      stream =
        Stream.map(rows, fn row ->
          send(test, {:encoded, row})
          Ch.RowBinary.encode_row(row, [:u8, :u8])
        end)

      log =
        capture_async_log(fn ->
          {:ok, conn} =
            Ch.start_link(database: Ch.Test.database(), port: port, idle_interval: 60_000)

          # connect
          {:ok, stale} = :gen_tcp.accept(listen, 5_000)

          # handshake
          :ok = :gen_tcp.send(clickhouse, intercept_packets(stale))
          :ok = :gen_tcp.send(stale, intercept_packets(clickhouse))

          # disconnect before insert
          :ok = DBConnection.run(conn, fn _conn -> :ok end)
          :ok = :gen_tcp.shutdown(stale, :write)
          # Give the loopback FIN time to arrive while keeping the read side open.
          Process.sleep(50)

          insert =
            Task.async(fn ->
              Ch.query(
                conn,
                "insert into unknown_table(a,b) format RowBinary",
                stream,
                Keyword.merge(query_options, encode: false)
              )
            end)

          # reconnect
          {:ok, mint} = :gen_tcp.accept(listen, 5_000)

          # handshake
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

          # The stale socket was detected before sending, so the insert can be attempted safely.
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

          assert {:error, %Ch.Error{code: 60, message: message}} = Task.await(insert)
          assert message =~ ~r/UNKNOWN_TABLE/
          assert_receive {:encoded, [1, 2]}
          assert_receive {:encoded, [3, 4]}
          refute_received {:encoded, _row}
          refute_received {:tcp, ^stale, _bytes}
        end)

      assert log =~ "disconnected: ** (Mint.TransportError) socket closed"
    end

    test "warns on different server name", ctx do
      %{port: port, listen: listen, clickhouse: clickhouse, query_options: query_options} = ctx
      test = self()

      header = "X-ClickHouse-Server-Display-Name"
      %Result{headers: headers} = Ch.Test.query("select 1")
      {_, expected_name} = List.keyfind!(headers, String.downcase(header), 0)

      log =
        capture_async_log(fn ->
          {:ok, conn} = Ch.start_link(port: port)

          # connect
          {:ok, mint} = :gen_tcp.accept(listen)

          # handshake
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
          :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

          spawn_link(fn ->
            assert {:ok, %Result{rows: [[1]]}} = Ch.query(conn, "select 1", [], query_options)
            send(test, :done)
          end)

          # query
          :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))

          response =
            String.replace(
              intercept_packets(clickhouse),
              "#{header}: #{expected_name}",
              "#{header}: not-#{expected_name}"
            )

          :ok = :gen_tcp.send(mint, response)

          assert_receive :done
        end)

      assert log =~
               "[warning] Server mismatch detected." <>
                 " Expected \"#{expected_name}\" but got \"not-#{expected_name}\"!" <>
                 " Connection pooling might be unstable."
    end
  end

  describe "close-delimited responses" do
    @describetag capture_log: true

    setup %{port: port, listen: listen, clickhouse: clickhouse, query_options: query_options} do
      conn = start_supervised!({Ch, port: port})
      {:ok, mint} = :gen_tcp.accept(listen, 5_000)

      :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
      :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

      {:ok, conn: conn, mint: mint, query_options: Keyword.put(query_options, :decode, false)}
    end

    test "returns a query error if the checkout closes a partial body", ctx do
      %{conn: conn, mint: mint, query_options: query_options} = ctx
      opts = Keyword.put(query_options, :timeout, 500)
      query = Task.async(fn -> Ch.query(conn, "SELECT 1", [], opts) end)

      _request = intercept_packets(mint)
      :ok = send_close_delimited_response(mint, "partial body")

      assert {:error, %Mint.TransportError{reason: :closed}} = Task.await(query)
      assert_receive {:tcp_closed, ^mint}
    end

    test "returns a complete query body when the peer closes the socket", ctx do
      %{conn: conn, mint: mint, query_options: query_options} = ctx
      query = Task.async(fn -> Ch.query(conn, "SELECT 1", [], query_options) end)

      _request = intercept_packets(mint)
      :ok = send_close_delimited_response(mint, "complete body")
      :ok = :gen_tcp.close(mint)

      assert {:ok, %Result{data: data}} = Task.await(query)
      assert IO.iodata_to_binary(data) == "complete body"
    end

    test "raises a stream error if the checkout closes a partial body", ctx do
      %{conn: conn, mint: mint, query_options: query_options} = ctx

      stream =
        Task.async(fn ->
          assert_raise Mint.TransportError, fn ->
            DBConnection.run(
              conn,
              fn conn -> conn |> Ch.stream("SELECT 1", [], query_options) |> Enum.to_list() end,
              timeout: 500
            )
          end
        end)

      _request = intercept_packets(mint)
      :ok = send_close_delimited_response(mint, "partial body")

      assert %Mint.TransportError{reason: :closed} = Task.await(stream)
      assert_receive {:tcp_closed, ^mint}
    end
  end

  describe "lost INSERT acknowledgements" do
    @describetag capture_log: true

    setup %{port: port} do
      direct = start_supervised!({Ch, database: Ch.Test.database()}, id: :direct)
      table = "insert_retry_#{System.unique_integer([:positive])}"
      Ch.query!(direct, "CREATE TABLE #{table}(n UInt8) ENGINE Memory")
      on_exit(fn -> Ch.Test.query("DROP TABLE IF EXISTS #{table}") end)

      conn =
        start_supervised!(
          {Ch, port: port, database: Ch.Test.database(), idle_interval: 60_000},
          id: :proxied
        )

      {:ok, conn: conn, direct: direct, table: table}
    end

    test "does not replay an ordinary INSERT", ctx do
      assert_lost_acknowledgement(ctx, fn ->
        Ch.query!(ctx.conn, "INSERT INTO #{ctx.table} VALUES (42)", [], ctx.query_options)
      end)
    end

    test "does not replay an Enumerable RowBinary INSERT", ctx do
      data = Stream.map([[42]], &Ch.RowBinary.encode_row(&1, ["UInt8"]))
      options = Keyword.put(ctx.query_options, :encode, false)

      assert_lost_acknowledgement(ctx, fn ->
        Ch.query!(ctx.conn, "INSERT INTO #{ctx.table} FORMAT RowBinary", data, options)
      end)
    end

    test "does not replay a Collectable INSERT at EOF", ctx do
      chunks = [Ch.RowBinary.encode_row([42], ["UInt8"])]
      options = Keyword.put(ctx.query_options, :encode, false)

      assert_lost_acknowledgement(ctx, fn ->
        DBConnection.run(ctx.conn, fn conn ->
          Enum.into(
            chunks,
            Ch.stream(conn, "INSERT INTO #{ctx.table} FORMAT RowBinary", [], options)
          )
        end)
      end)
    end
  end

  describe "stream" do
    test "returns the transport error when the checkout times out during declaration", ctx do
      %{port: port, listen: listen, clickhouse: clickhouse, query_options: query_options} = ctx
      conn = start_supervised!({Ch, port: port})
      {:ok, mint} = :gen_tcp.accept(listen, 5_000)
      :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
      :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

      capture_async_log(fn ->
        stream =
          Task.async(fn ->
            assert_raise Mint.TransportError, fn ->
              DBConnection.run(
                conn,
                fn conn -> conn |> Ch.stream("SELECT 1", [], query_options) |> Enum.to_list() end,
                timeout: 500
              )
            end
          end)

        _request = intercept_packets(mint)
        assert %Mint.TransportError{reason: :closed} = Task.await(stream)
      end)
    end

    test "preserves ClickHouse error metadata without the exception code header", ctx do
      %{port: port, listen: listen, clickhouse: clickhouse, query_options: query_options} = ctx
      {:ok, conn} = Ch.start_link(port: port)
      {:ok, mint} = :gen_tcp.accept(listen)

      # handshake
      :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
      :ok = :gen_tcp.send(mint, intercept_packets(clickhouse))

      stream =
        Task.async(fn ->
          assert_raise Ch.Error, fn ->
            DBConnection.run(conn, fn conn ->
              conn |> Ch.stream("select ", [], query_options) |> Enum.to_list()
            end)
          end
        end)

      :ok = :gen_tcp.send(clickhouse, intercept_packets(mint))
      response = intercept_packets(clickhouse)
      response = Regex.replace(~r/^x-clickhouse-exception-code: [^\r\n]+\r\n/im, response, "")
      :ok = :gen_tcp.send(mint, response)

      assert %Ch.Error{
               status: 400,
               headers: headers,
               code: nil,
               message: "Code: 62. DB::Exception: Syntax error:" <> _
             } = error = Task.await(stream)

      query_id = Ch.Error.query_id(error)
      assert {"x-clickhouse-query-id", query_id} in headers
      assert is_binary(query_id) and query_id != ""
    end
  end

  defp assert_lost_acknowledgement(ctx, insert) do
    {:ok, mint} = :gen_tcp.accept(ctx.listen, 5_000)

    # Forward the handshake.
    :ok = :gen_tcp.send(ctx.clickhouse, intercept_packets(mint))
    :ok = :gen_tcp.send(mint, intercept_packets(ctx.clickhouse))

    task = Task.async(fn -> assert_raise Mint.TransportError, insert end)
    :ok = :gen_tcp.send(ctx.clickhouse, intercept_packets(mint))

    # ClickHouse committed the INSERT, but its successful response never reaches Ch.
    response = intercept_packets(ctx.clickhouse)
    assert response =~ "HTTP/1.1 200"
    assert Ch.query!(ctx.direct, "SELECT count(*) FROM #{ctx.table}").rows == [[1]]
    :ok = :gen_tcp.close(mint)

    assert %Mint.TransportError{reason: :closed} = Task.await(task)
    assert Ch.query!(ctx.direct, "SELECT count(*) FROM #{ctx.table}").rows == [[1]]
  end

  defp assert_times_out_across_reads(socket, <<first, second, _rest::binary>>) do
    :ok = :gen_tcp.send(socket, <<first>>)
    refute_receive {:tcp_closed, ^socket}, 500
    :ok = :gen_tcp.send(socket, <<second>>)

    # The connection closes before another full receive timeout elapses.
    assert_receive {:tcp_closed, ^socket}, 550
  end

  defp send_close_delimited_response(socket, body) do
    :gen_tcp.send(socket, ["HTTP/1.1 200 OK\r\nConnection: close\r\n\r\n", body])
  end

  defp first_byte(binary) do
    :binary.part(binary, 0, 1)
  end
end
