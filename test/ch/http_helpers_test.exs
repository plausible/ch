defmodule Ch.HTTPHelpersTest do
  use ExUnit.Case, async: true

  alias Ch.HTTP

  test "inserts pre-encoded rows and reads them back on the same passive connection" do
    Ch.Test.query("CREATE TABLE http_rows (n UInt8) ENGINE Memory")
    on_exit(fn -> Ch.Test.query("DROP TABLE http_rows") end)

    {:ok, conn} = Mint.HTTP1.connect(:http, "localhost", 8123, mode: :passive)
    opts = [database: Ch.Test.database()]
    body = ["INSERT INTO http_rows FORMAT RowBinary\n", [<<1>> | <<2>>]]
    request = HTTP.encode_request(body, %{}, opts)

    assert {:error, ^conn, %Mint.TransportError{reason: :timeout}} =
             HTTP.request(conn, request, 0)

    assert {:ok, conn, 200, headers, data} = HTTP.request(conn, request, 5_000)
    assert {:ok, %Ch.Result{num_rows: 2}} = HTTP.decode_response(200, headers, data)

    request =
      HTTP.encode_request("SELECT n FROM http_rows WHERE n > {min:UInt8}", %{min: 1}, opts)

    assert {:ok, conn, 200, headers, data} = HTTP.request(conn, request, :infinity)

    assert {:ok, %Ch.Result{columns: ["n"], types: ["UInt8"], rows: [[2]]}} =
             HTTP.decode_response(200, headers, data)

    assert {:ok, %Ch.Result{data: ^data, rows: nil}} =
             HTTP.decode_response(200, headers, data, decode: false)

    assert {:ok, _} = Mint.HTTP1.close(conn)
  end

  test "keeps the query ID and ClickHouse error on a failed request" do
    {:ok, conn} = Mint.HTTP1.connect(:http, "localhost", 8123, mode: :passive)

    id = "ch-http-error-#{System.unique_integer([:positive])}"
    request = HTTP.encode_request("wat", %{}, settings: [query_id: id])

    assert {:ok, conn, status, headers, data} = HTTP.request(conn, request, 5_000)

    assert {:error, %Ch.Error{status: ^status, code: 62} = error} =
             HTTP.decode_response(status, headers, data)

    assert Ch.Error.query_id(error) == id
    assert error.message =~ "Syntax error"
    assert {:ok, _} = Mint.HTTP1.close(conn)

    {:ok, conn} = Mint.HTTP1.connect(:http, "localhost", 8123)
    {:ok, conn, ref} = HTTP.request(conn, request)

    {conn, events} = collect(conn, :raw)
    assert {:error, ^ref, %Ch.Error{code: 62} = error} = List.last(events)
    assert Ch.Error.query_id(error) == id
    assert {:ok, _} = Mint.HTTP1.close(conn)
  end

  test "streams one response at a time and reuses the connection" do
    {:ok, conn} = Mint.HTTP1.connect(:http, "localhost", 8123)
    request = HTTP.encode_request("SELECT number, [toString(number)] AS s FROM numbers(2)")
    {:ok, conn, ref} = HTTP.request(conn, request)
    assert :unknown = HTTP.stream(conn, :unrelated)
    assert_raise ArgumentError, ~r/outstanding requests/, fn -> HTTP.request(conn, request) end

    {conn, events} = collect(conn)
    assert {:columns, ref, ["number", "s"], ["UInt64", "Array(String)"]} in events
    assert for({:rows, ^ref, rows} <- events, do: rows) == [[[0, ["0"]]], [[1, ["1"]]]]
    assert {:done, ^ref} = List.last(events)

    {:ok, conn, ref} = HTTP.request(conn, HTTP.encode_request("SELECT 42"))
    {conn, events} = collect(conn, :raw)
    data = for {:data, ^ref, chunk} <- events, into: "", do: chunk
    assert [_, _, [42]] = Ch.RowBinary.decode_names_and_types_and_rows(data)
    assert {:done, ^ref} = List.last(events)
    assert {:ok, _} = Mint.HTTP1.close(conn)
  end

  test "streams large compressed rows" do
    value = String.duplicate("abc", 200_000)
    encodings = if Code.ensure_loaded?(:zstd), do: ~w(gzip zstd), else: ~w(gzip)

    for encoding <- encodings do
      {:ok, conn} = Mint.HTTP1.connect(:http, "localhost", 8123)

      request =
        HTTP.encode_request("SELECT repeat('abc', 200000)", %{},
          headers: [{"accept-encoding", encoding}],
          settings: [enable_http_compression: 1]
        )

      {:ok, conn, ref} = HTTP.request(conn, request)
      {conn, events} = collect(conn)
      assert {:headers, ^ref, headers} = List.keyfind(events, :headers, 0)
      assert {"content-encoding", encoding} in headers
      assert {:rows, ref, [[value]]} in events
      assert {:done, ^ref} = List.last(events)
      assert {:ok, _} = Mint.HTTP1.close(conn)
    end
  end

  # Split the live response so the test doesn't depend on TCP packet boundaries.
  defp collect(conn, decoder \\ :decode) do
    assert_receive {:tcp, socket, data}, 5_000
    bytes = :binary.bin_to_list(data)

    {events, {conn, decoder}} =
      Enum.flat_map_reduce(bytes, {conn, decoder}, fn byte, {conn, decoder} ->
        assert {:ok, conn, events, decoder} = HTTP.stream(conn, {:tcp, socket, <<byte>>}, decoder)
        {events, {conn, decoder}}
      end)

    if decoder == :done do
      assert Mint.HTTP1.open_request_count(conn) == 0
      {conn, events}
    else
      {conn, rest} = collect(conn, decoder)
      {conn, events ++ rest}
    end
  end
end
