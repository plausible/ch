defmodule Ch.HTTPHelpersTest do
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

  test "decodes compressed rows and errors and keeps raw bytes on request" do
    headers = [
      {"content-encoding", "gzip"},
      {"x-clickhouse-format", "RowBinaryWithNamesAndTypes"}
    ]

    data = :zlib.gzip([Ch.RowBinary.encode_names_and_types(["n"], ["UInt8"]), <<42>>])

    assert {:ok, %Ch.Result{rows: [[42]], num_rows: 1}} = HTTP.decode_response(200, headers, data)

    assert {:ok, %Ch.Result{data: ^data}} =
             HTTP.decode_response(200, headers, data, decode: false)

    assert {:error, %Ch.Error{message: "bad query"}} =
             HTTP.decode_response(400, headers, :zlib.gzip("bad query"))
  end

  test "reads the written row count from the summary for empty responses" do
    headers = [
      {"x-clickhouse-format", "RowBinaryWithNamesAndTypes"},
      {"x-clickhouse-summary", ~s({"written_rows":"2"})}
    ]

    for headers <- [headers, [{"content-encoding", "gzip"} | headers]], data <- [[], "", [""]] do
      assert {:ok, %Ch.Result{num_rows: 2, rows: nil, data: ^data}} =
               HTTP.decode_response(200, headers, data)
    end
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
      client = HTTP.new(conn)
      {:ok, client, ref} = HTTP.request(client, request)
      assert Ch.Test.intercept_packets(server) =~ "POST /?param_n=42 HTTP/1.1"
      {:ok, client: client, server: server, ref: ref}
    end

    test "keeps the decoder in the client if a second request fails", %{client: client, ref: ref} do
      header = Ch.RowBinary.encode_names_and_types(["n"], ["UInt16"])

      {client, events} =
        feed(client, [response_headers(IO.iodata_length(header) + 2), header, <<42>>])

      assert {:columns, ref, ["n"], ["UInt16"]} in events
      assert Map.keys(client.responses) == [ref]
      assert Mint.HTTP.get_private(client.conn, HTTP) == nil

      assert {:error, client, %Mint.HTTPError{}} =
               HTTP.request(client, {"POST", "/invalid path", [], ""})

      {client, events} = feed(client, [<<0>>])
      assert [{:rows, ^ref, [[42]]}, {:done, ^ref}] = events
      assert client.responses == %{}
      assert {:ok, _} = HTTP.close(client)
    end

    test "closing a client drops pending compressed responses", %{client: client} do
      {client, _} =
        feed(client, [response_headers(100, "Content-Encoding: gzip\r\n"), <<31, 139>>])

      assert {:ok, client} = HTTP.close(client)
      assert client.responses == %{}
      refute Mint.HTTP.open?(client.conn)

      assert {:error, ^client, %Mint.HTTPError{}} =
               HTTP.request(client, HTTP.encode_request("SELECT 1"))
    end

    test "delivers data before completion and ignores unrelated messages", %{
      client: client,
      server: server,
      ref: ref
    } do
      assert :unknown = HTTP.stream(client, :unrelated)
      assert :unknown = HTTP.stream(client, {:tcp, server, "other socket"})
      :ok = :gen_tcp.send(server, "HTTP/1.1 200 OK\r\nContent-Length: 2\r\n\r\n4")
      {client, events} = stream_until(client, {:data, ref, "4"}, [])
      assert [{:status, ^ref, 200}, {:headers, ^ref, _}, {:data, ^ref, "4"}] = events

      :ok = :gen_tcp.send(server, "2")
      {client, events} = stream_until(client, {:done, ref}, [])
      assert [{:data, ^ref, "2"}, {:done, ^ref}] = events
      assert Mint.HTTP.open_request_count(client.conn) == 0
      assert {:ok, _} = HTTP.close(client)
    end

    test "emits a complete row while the next string is still in flight", %{
      client: client,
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

      {client, events} = stream_until(client, {:rows, ref, [[1, "one"]]}, [])

      assert [
               {:status, ^ref, 100},
               {:headers, ^ref, []},
               {:status, ^ref, 200},
               {:headers, ^ref, _},
               {:columns, ^ref, ^names, ^types},
               {:rows, ^ref, [[1, "one"]]}
             ] = events

      :ok = :gen_tcp.send(server, rest)
      {client, events} = stream_until(client, {:done, ref}, [])
      assert [{:rows, ^ref, [[2, ^text]]}, {:done, ^ref}] = events
      assert {:ok, _} = HTTP.close(client)
    end

    test "resumes a fragmented header and nested values one byte at a time", %{
      client: client,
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

      {client, events} =
        feed(client, [response_headers(byte_size(body)) | :binary.bin_to_list(body)])

      assert [
               {:status, ^ref, 200},
               {:headers, ^ref, _},
               {:columns, ^ref, ^names, ^types},
               {:rows, ^ref, [one]},
               {:rows, ^ref, [two]},
               {:done, ^ref}
             ] = events

      assert [one, two] == rows
      assert {:ok, _} = HTTP.close(client)
    end

    test "handles empty results and keeps pipelined requests separate", %{
      client: client,
      ref: ref
    } do
      header = IO.iodata_to_binary(Ch.RowBinary.encode_names_and_types(["n"], ["UInt8"]))
      request = HTTP.encode_request("SELECT 42")
      {:ok, client, raw} = HTTP.request(client, request, decode: false)
      {:ok, client, decoded} = HTTP.request(client, request)
      data = header <> <<42>>

      {client, events} =
        feed(client, [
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

      assert {:ok, _} = HTTP.close(client)
    end

    test "reports a truncated header or row instead of successful completion", %{
      client: client,
      ref: first
    } do
      header =
        IO.iodata_to_binary(Ch.RowBinary.encode_names_and_types(["n", "s"], ["UInt8", "String"]))

      {:ok, client, second} = HTTP.request(client, HTTP.encode_request("SELECT 1"))

      {client, events} =
        feed(client, [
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

      assert {:ok, _} = HTTP.close(client)
    end

    test "reports a ClickHouse error with trailers", %{client: client, ref: ref} do
      {client, events} =
        feed(client, [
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
      assert {:ok, _} = HTTP.close(client)
    end

    test "finishes a bodyless response even when compression is advertised", %{
      client: client,
      ref: ref
    } do
      {client, events} = feed(client, [response_headers(0, "Content-Encoding: gzip\r\n")])
      assert [{:status, ^ref, 200}, {:headers, ^ref, _}, {:done, ^ref}] = events
      assert {:ok, _} = HTTP.close(client)
    end

    test "emits one error for an impossible schema and drains the remaining bytes", %{
      client: client,
      ref: ref
    } do
      {client, events} = feed(client, [response_headers(3), <<0, 1>>, <<2>>])

      assert [{:status, ^ref, 200}, {:headers, ^ref, _}, {:error, ^ref, %ArgumentError{}}] =
               events

      assert Mint.HTTP.open_request_count(client.conn) == 0
      assert {:ok, _} = HTTP.close(client)
    end

    test "reports incomplete headers even at an exact field boundary", %{client: client, ref: ref} do
      {client, events} = feed(client, [response_headers(3), <<1, 1, ?n>>])

      assert [{:status, ^ref, 200}, {:headers, ^ref, _}, {:error, ^ref, %ArgumentError{}}] =
               events

      assert {:ok, _} = HTTP.close(client)
    end

    test "decodes gzip one byte at a time", %{client: client, ref: ref} do
      body = [Ch.RowBinary.encode_names_and_types(["n"], ["UInt8"]), <<42>>]
      assert_bytewise_stream(client, ref, "gzip", :zlib.gzip(body))
    end

    test "reports a truncated gzip trailer after the last complete row", %{
      client: client,
      ref: ref
    } do
      data = :zlib.gzip([Ch.RowBinary.encode_names_and_types(["n"], ["UInt8"]), <<42>>])
      truncated = binary_part(data, 0, byte_size(data) - 1)

      {client, events} =
        feed(client, [
          response_headers(byte_size(truncated), "Content-Encoding: gzip\r\n"),
          truncated
        ])

      assert [
               {:status, ^ref, 200},
               {:headers, ^ref, _},
               {:columns, ^ref, ["n"], ["UInt8"]},
               {:rows, ^ref, [[42]]},
               {:error, ^ref, %ErlangError{original: :data_error}}
             ] = events

      assert client.responses == %{}
      assert {:ok, _} = HTTP.close(client)
    end

    if Code.ensure_loaded?(:zstd) do
      test "decodes Zstd one byte at a time", %{client: client, ref: ref} do
        body = [Ch.RowBinary.encode_names_and_types(["n"], ["UInt8"]), <<42>>]
        assert_bytewise_stream(client, ref, "zstd", IO.iodata_to_binary(:zstd.compress(body)))
      end

      test "drains a large Zstd row from one socket message", %{client: client, ref: ref} do
        value = String.duplicate("abc", 200_000)
        header = Ch.RowBinary.encode_names_and_types(["s"], ["String"])
        body = [header, Ch.RowBinary.encode_rows([[value]], ["String"])]
        data = IO.iodata_to_binary(:zstd.compress(body))

        {client, events} =
          feed(client, [response_headers(byte_size(data), "Content-Encoding: zstd\r\n"), data])

        assert [
                 {:status, ^ref, 200},
                 {:headers, ^ref, _},
                 {:columns, ^ref, ["s"], ["String"]},
                 {:rows, ^ref, [[^value]]},
                 {:done, ^ref}
               ] = events

        assert {:ok, _} = HTTP.close(client)
      end
    end

    test "releases the client decoders on transport failure", %{client: client, server: server} do
      :ok = :gen_tcp.close(server)
      assert_receive {:tcp_closed, _} = message, 1_000

      assert {:error, client, %Mint.TransportError{reason: :closed}, []} =
               HTTP.stream(client, message)

      assert client.responses == %{}
      refute Mint.HTTP.open?(client.conn)
    end
  end

  defp assert_bytewise_stream(client, ref, encoding, data) do
    {client, events} =
      feed(client, [
        response_headers(byte_size(data), "Content-Encoding: #{encoding}\r\n")
        | :binary.bin_to_list(data)
      ])

    assert [
             {:status, ^ref, 200},
             {:headers, ^ref, _},
             {:columns, ^ref, ["n"], ["UInt8"]},
             {:rows, ^ref, [[42]]},
             {:done, ^ref}
           ] = events

    assert {:ok, _} = HTTP.close(client)
  end

  defp response_headers(size, extra \\ "") do
    "HTTP/1.1 200 OK\r\nX-ClickHouse-Format: RowBinaryWithNamesAndTypes\r\n#{extra}Content-Length: #{size}\r\n\r\n"
  end

  # Control the exact socket message boundaries without relying on TCP packet sizes.
  defp feed(client, chunks) do
    socket = Mint.HTTP.get_socket(client.conn)

    {events, client} =
      Enum.flat_map_reduce(chunks, client, fn chunk, client ->
        message = {:tcp, socket, IO.iodata_to_binary([chunk])}
        assert {:ok, client, events} = HTTP.stream(client, message)
        {events, client}
      end)

    {client, events}
  end

  defp stream_until(client, target, acc) do
    assert_receive {:tcp, _, _} = message, 1_000
    assert {:ok, client, events} = HTTP.stream(client, message)

    if target in events do
      {client, acc ++ events}
    else
      stream_until(client, target, acc ++ events)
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
end
