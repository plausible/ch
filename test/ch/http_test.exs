defmodule Ch.HTTPTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  doctest Ch.HTTP

  alias Ch.HTTP

  test "encodes parameters and preserves the exact iodata supplied by the caller" do
    body = ["INSERT INTO {table:Identifier} FORMAT RowBinary\n", [<<1>> | <<2>>]]

    assert {"POST", path, headers, ^body} =
             HTTP.encode_request(body, %{"table" => "events"},
               database: "default",
               username: "reader",
               settings: [async_insert: 0],
               headers: [{"X-ClickHouse-Database", "app"}]
             )

    assert URI.decode_query(URI.parse(path).query) == %{
             "param_table" => "events",
             "async_insert" => "0"
           }

    assert for({"x-clickhouse-database", db} <- headers, do: db) == ["app"]
    assert {"x-clickhouse-user", "reader"} in headers
  end

  test "decodes response iodata and leaves raw bytes intact" do
    headers = [{"X-ClickHouse-Format", "RowBinaryWithNamesAndTypes"}]
    data = [Ch.RowBinary.encode_names_and_types(["n"], ["UInt8"]), <<42>>]

    assert {:ok, %Ch.Result{columns: ["n"], types: ["UInt8"], rows: [[42]]}} =
             HTTP.decode_response(200, headers, data)

    assert {:ok, %Ch.Result{data: ^data, rows: nil}} =
             HTTP.decode_response(200, headers, data, decode: false)
  end

  test "handles an error response from another HTTP client" do
    headers = [{"X-ClickHouse-Query-Id", "q1"}, {"X-ClickHouse-Exception-Code", "62"}]

    assert {:error, %Ch.Error{status: 400, code: 62, message: "syntax error"} = error} =
             HTTP.decode_response(400, headers, ["syntax ", "error"])

    assert Ch.Error.query_id(error) == "q1"
  end

  test "uses caller-owned Mint state for successive requests without a pool" do
    {:ok, conn} = Mint.HTTP1.connect(:http, "localhost", 8123, mode: :passive)
    request = HTTP.encode_request("SELECT {n:UInt8}", %{"n" => 42})

    assert {:error, ^conn, %Mint.TransportError{reason: :timeout}} =
             HTTP.request(conn, request, 0)

    assert {:ok, conn, status, headers, data} =
             HTTP.request(conn, HTTP.encode_request("SELECT missing_column"), 5_000)

    assert {:error, %Ch.Error{}} = HTTP.decode_response(status, headers, data)
    assert {:ok, conn, 200, headers, data} = HTTP.request(conn, request, :infinity)
    assert {:ok, %Ch.Result{rows: [[42]]}} = HTTP.decode_response(200, headers, data)
    assert {:ok, _} = Mint.HTTP1.close(conn)
  end

  describe "active Mint connections" do
    setup do
      {:ok, listener} = :gen_tcp.listen(0, [:binary, ip: {127, 0, 0, 1}, active: true])
      {:ok, port} = :inet.port(listener)
      {:ok, conn} = Mint.HTTP1.connect(:http, "127.0.0.1", port, mode: :active)
      {:ok, server} = :gen_tcp.accept(listener, 1_000)
      :ok = :gen_tcp.close(listener)
      request = HTTP.encode_request("SELECT {n:UInt8}", %{"n" => 42}, format: "CSV")
      {:ok, conn, ref} = HTTP.request(conn, request)
      assert Ch.Test.intercept_packets(server) =~ "POST /?param_n=42 HTTP/1.1"
      {:ok, conn: conn, server: server, ref: ref}
    end

    test "delivers data before completion and ignores unrelated messages", %{
      conn: conn,
      server: server,
      ref: ref
    } do
      assert :unknown = HTTP.stream(conn, :unrelated)
      assert :unknown = HTTP.stream(conn, {:tcp, server, "other socket"})
      :ok = :gen_tcp.send(server, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n4")
      {conn, events} = stream_until(conn, {:data, ref, "4"}, [])
      assert [{:status, ^ref, 200}, {:headers, ^ref, _}, {:data, ^ref, "4"}] = events

      :ok = :gen_tcp.send(server, "2")
      {conn, events} = stream_until(conn, {:done, ref}, [])
      assert [{:data, ^ref, "2"}, {:done, ^ref}] = events
      assert Mint.HTTP.open_request_count(conn) == 0
      assert {:ok, _} = Mint.HTTP.close(conn)
    end

    test "emits a complete row while the next string is still in flight", %{
      conn: conn,
      server: server,
      ref: ref
    } do
      names = ["id", "text"]
      types = ["UInt8", "String"]
      header = Ch.RowBinary.encode_names_and_types(names, types)
      text = String.duplicate("é", 70)
      rows = Ch.RowBinary.encode_rows([[1, "one"], [2, text]], types)
      <<first::binary-size(7), rest::binary>> = IO.iodata_to_binary(rows)
      size = IO.iodata_length([header, rows])

      :ok =
        :gen_tcp.send(server, [
          "HTTP/1.1 100 Continue\r\n\r\n",
          response_headers(size),
          header,
          first
        ])

      {conn, events} = stream_until(conn, {:rows, ref, [[1, "one"]]}, [])

      assert [
               {:status, ^ref, 100},
               {:headers, ^ref, []},
               {:status, ^ref, 200},
               {:headers, ^ref, _},
               {:columns, ^ref, ^names, ^types},
               {:rows, ^ref, [[1, "one"]]}
             ] = events

      :ok = :gen_tcp.send(server, rest)
      {conn, events} = stream_until(conn, {:done, ref}, [])
      assert [{:rows, ^ref, [[2, ^text]]}, {:done, ^ref}] = events
      assert {:ok, _} = Mint.HTTP.close(conn)
    end

    test "resumes a fragmented header and nested values one byte at a time", %{
      conn: conn,
      ref: ref
    } do
      names = [String.duplicate("n", 130), "tag"]
      types = ["Array(Nullable(String))", "UInt8"]
      rows = [[["hello", nil, String.duplicate("字", 55)], 1], [[], 2]]

      body =
        IO.iodata_to_binary([
          Ch.RowBinary.encode_names_and_types(names, types),
          Ch.RowBinary.encode_rows(rows, types)
        ])

      {conn, events} = feed(conn, [response_headers(byte_size(body)) | :binary.bin_to_list(body)])

      assert [
               {:status, ^ref, 200},
               {:headers, ^ref, _},
               {:columns, ^ref, ^names, ^types},
               {:rows, ^ref, [one]},
               {:rows, ^ref, [two]},
               {:done, ^ref}
             ] = events

      assert [one, two] == rows
      assert {:ok, _} = Mint.HTTP.close(conn)
    end

    test "handles empty results and keeps pipelined requests separate", %{conn: conn, ref: ref} do
      header = IO.iodata_to_binary(Ch.RowBinary.encode_names_and_types(["n"], ["UInt8"]))
      request = HTTP.encode_request("SELECT 42")
      {:ok, conn, raw} = HTTP.request(conn, request, decode: false)
      {:ok, conn, decoded} = HTTP.request(conn, request)
      data = header <> <<42>>

      {conn, events} =
        feed(conn, [
          [
            response_headers(byte_size(header)),
            header,
            response_headers(byte_size(data)),
            data,
            response_headers(byte_size(data)),
            data
          ]
        ])

      assert [
               {:status, ^ref, 200},
               {:headers, ^ref, _},
               {:columns, ^ref, ["n"], ["UInt8"]},
               {:done, ^ref},
               {:status, ^raw, 200},
               {:headers, ^raw, _},
               {:data, ^raw, ^data},
               {:done, ^raw},
               {:status, ^decoded, 200},
               {:headers, ^decoded, _},
               {:columns, ^decoded, ["n"], ["UInt8"]},
               {:rows, ^decoded, [[42]]},
               {:done, ^decoded}
             ] = events

      assert {:ok, _} = Mint.HTTP.close(conn)
    end

    test "reports a truncated header or row instead of successful completion", %{
      conn: conn,
      ref: first
    } do
      header =
        IO.iodata_to_binary(Ch.RowBinary.encode_names_and_types(["n", "s"], ["UInt8", "String"]))

      {:ok, conn, second} = HTTP.request(conn, HTTP.encode_request("SELECT 1"))

      {conn, events} =
        feed(conn, [
          [response_headers(2), <<1, 3>>, response_headers(byte_size(header) + 1), header, <<1>>]
        ])

      assert [
               {:status, ^first, 200},
               {:headers, ^first, _},
               {:error, ^first, %ArgumentError{}},
               {:status, ^second, 200},
               {:headers, ^second, _},
               {:columns, ^second, _, _},
               {:error, ^second, %ArgumentError{}}
             ] = events

      assert {:ok, _} = Mint.HTTP.close(conn)
    end

    test "reports a ClickHouse error with trailers", %{conn: conn, ref: ref} do
      {conn, events} =
        feed(conn, [
          "HTTP/1.1 400 Bad Request\r\nX-ClickHouse-Exception-Code: 62\r\nTransfer-Encoding: chunked\r\nTrailer: X-ClickHouse-Query-Id\r\n\r\n3\r\nbad\r\n",
          "0\r\nX-ClickHouse-Query-Id: q1\r\n\r\n"
        ])

      assert [
               {:status, ^ref, 400},
               {:headers, ^ref, _},
               {:headers, ^ref, _},
               {:error, ^ref, %Ch.Error{message: "bad", code: 62, status: 400} = error}
             ] = events

      assert Ch.Error.query_id(error) == "q1"
      assert {:ok, _} = Mint.HTTP.close(conn)
    end

    test "finishes a bodyless response even when compression is advertised", %{
      conn: conn,
      ref: ref
    } do
      {conn, events} = feed(conn, [response_headers(0, "Content-Encoding: gzip\r\n")])
      assert [{:status, ^ref, 200}, {:headers, ^ref, _}, {:done, ^ref}] = events
      assert {:ok, _} = Mint.HTTP.close(conn)
    end

    test "emits one error for an impossible schema and drains the remaining bytes", %{
      conn: conn,
      ref: ref
    } do
      {conn, events} = feed(conn, [response_headers(3), <<0, 1>>, <<2>>])

      assert [{:status, ^ref, 200}, {:headers, ^ref, _}, {:error, ^ref, %ArgumentError{}}] =
               events

      assert Mint.HTTP.open_request_count(conn) == 0
      assert {:ok, _} = Mint.HTTP.close(conn)
    end

    test "reports incomplete headers even at an exact field boundary", %{conn: conn, ref: ref} do
      {conn, events} = feed(conn, [response_headers(3), <<1, 1, ?n>>])

      assert [{:status, ^ref, 200}, {:headers, ^ref, _}, {:error, ^ref, %ArgumentError{}}] =
               events

      assert {:ok, _} = Mint.HTTP.close(conn)
    end

    test "decompresses RowBinary before parsing", %{conn: conn, ref: ref} do
      data = :zlib.gzip([Ch.RowBinary.encode_names_and_types(["n"], ["UInt8"]), <<42>>])

      {conn, events} =
        feed(conn, [
          response_headers(byte_size(data), "Content-Encoding: gzip\r\n")
          | :binary.bin_to_list(data)
        ])

      assert [
               {:status, ^ref, 200},
               {:headers, ^ref, _},
               {:columns, ^ref, ["n"], ["UInt8"]},
               {:rows, ^ref, [[42]]},
               {:done, ^ref}
             ] = events

      assert {:ok, _} = Mint.HTTP.close(conn)
    end

    test "returns the connection and events on transport failure", %{conn: conn, server: server} do
      :ok = :gen_tcp.close(server)
      assert_receive {:tcp_closed, _} = message, 1_000

      assert {:error, conn, %Mint.TransportError{reason: :closed}, []} =
               HTTP.stream(conn, message)

      refute Mint.HTTP.open?(conn)
    end
  end

  defp response_headers(size, extra \\ "") do
    "HTTP/1.1 200 OK\r\nX-ClickHouse-Format: RowBinaryWithNamesAndTypes\r\n#{extra}Content-Length: #{size}\r\n\r\n"
  end

  # Control the exact socket message boundaries without relying on TCP packet sizes.
  defp feed(conn, chunks) do
    socket = Mint.HTTP.get_socket(conn)

    {events, conn} =
      Enum.flat_map_reduce(chunks, conn, fn chunk, conn ->
        message = {:tcp, socket, IO.iodata_to_binary([chunk])}
        assert {:ok, conn, events} = HTTP.stream(conn, message)
        {events, conn}
      end)

    {conn, events}
  end

  defp stream_until(conn, target, acc) do
    assert_receive {:tcp, _, _} = message, 1_000
    assert {:ok, conn, events} = HTTP.stream(conn, message)

    if target in events do
      {conn, acc ++ events}
    else
      stream_until(conn, target, acc ++ events)
    end
  end

  property "timeout to deadline to timeout preserves the remaining timeout" do
    check all timeout <- integer(0..60_000) do
      round_tripped = timeout |> Ch.HTTP.to_deadline() |> Ch.HTTP.to_timeout()

      assert round_tripped <= timeout
      assert round_tripped >= max(timeout - 50, 0)
    end
  end

  property "deadline to timeout to deadline preserves the absolute deadline" do
    check all offset <- integer(0..60_000) do
      deadline = {:deadline, System.monotonic_time(:millisecond) + offset}
      {:deadline, original_timestamp} = deadline

      {:deadline, round_tripped_timestamp} =
        deadline |> Ch.HTTP.to_timeout() |> Ch.HTTP.to_deadline()

      assert_in_delta round_tripped_timestamp, original_timestamp, 50
    end
  end

  describe "user-agent" do
    @describetag :slow
    setup do
      {:ok, ch: start_supervised!(Ch)}
    end

    test "sets user-agent to ch/<version> by default", %{ch: ch} do
      %Ch.Result{rows: [[123]], headers: resp_header} =
        Ch.query!(ch, "select 123")

      {"x-clickhouse-query-id", query_id} = List.keyfind!(resp_header, "x-clickhouse-query-id", 0)

      assert query_http_user_agent(ch, query_id) ==
               "ch/" <> Mix.Project.config()[:version]
    end

    test "uses the provided user-agent", %{ch: ch} do
      req_headers = [{"user-agent", "plausible/0.1.0"}]

      %Ch.Result{rows: [[123]], headers: resp_header} =
        Ch.query!(
          ch,
          "select 123",
          %{},
          headers: req_headers
        )

      {"x-clickhouse-query-id", query_id} = List.keyfind!(resp_header, "x-clickhouse-query-id", 0)
      assert query_http_user_agent(ch, query_id) == "plausible/0.1.0"
    end
  end

  defp query_http_user_agent(ch, query_id) do
    retry(fn ->
      %Ch.Result{rows: [[user_agent]]} =
        Ch.query!(
          ch,
          "select http_user_agent from system.query_log where query_id = {query_id:String} limit 1",
          %{"query_id" => query_id}
        )

      user_agent
    end)
  end

  defp retry(f) do
    try do
      f.()
    catch
      _, _ ->
        :timer.sleep(100)
        retry(f)
    end
  end
end
