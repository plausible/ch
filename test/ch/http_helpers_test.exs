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
