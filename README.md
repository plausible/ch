# Ch

[![Documentation badge](https://img.shields.io/badge/Documentation-ff69b4)](https://hexdocs.pm/ch)
[![Hex.pm badge](https://img.shields.io/badge/Package%20on%20hex.pm-informational)](https://hex.pm/packages/ch)

Ch is an Elixir HTTP client for [ClickHouse](https://clickhouse.com).
It sends SQL and pre-encoded data as one HTTP request. You can buffer the response
or consume HTTP events as they arrive.

This development branch uses NimblePool. Applications that depend on
DBConnection, including the current Ecto ClickHouse adapter, should stay on
the released API. Ch's Ecto type conversions remain available.

## Use your own HTTP client

`Ch.HTTP.encode_request/3` builds a request without opening a socket.
Give the method, path, headers and body to your HTTP client. Pass the complete
response to `Ch.HTTP.decode_response/4`, including trailers if present.
Both helpers work without a pool.

```elixir
{"POST", path, headers, body} =
  Ch.HTTP.encode_request("SELECT {n:UInt8}", %{"n" => 42})
```

If you already use Mint, `Ch.HTTP.request/3` can handle one request at a time
on a passive HTTP/1 connection. Keep the returned connection for the next
request. You control when to connect and close it.

```elixir
{:ok, conn} = Mint.HTTP1.connect(:http, "localhost", 8123, mode: :passive)
request = Ch.HTTP.encode_request("SELECT {n:UInt8}", %{"n" => 42})
{:ok, conn, status, headers, data} = Ch.HTTP.request(conn, request, 5_000)
{:ok, %Ch.Result{rows: [[42]]}} = Ch.HTTP.decode_response(status, headers, data)
{:ok, _} = Mint.HTTP1.close(conn)
```

An HTTP error still returns a complete response. The decoder turns it into
`{:error, %Ch.Error{}}`. On a transport failure, `request/3` returns
`{:error, conn, reason}`. Close that connection and avoid replaying an insert
whose outcome is unknown.

### Decode rows as they arrive

Wrap an active Mint connection with `Ch.HTTP.new/1`. The client holds the
connection and a decoder for each request. Keep the client returned by
`Ch.HTTP.request/2` and `Ch.HTTP.stream/2`, even when a message produces
no events. You can start using rows before the query finishes.

```elixir
defmodule Numbers do
  require Mint.HTTP

  def read(client, ref) do
    receive do
      message when Mint.HTTP.is_connection_message(client.conn, message) ->
        case Ch.HTTP.stream(client, message) do
          {:ok, client, events} ->
            Enum.each(events, fn
              {:columns, ^ref, names, types} -> IO.inspect(Enum.zip(names, types))
              {:rows, ^ref, rows} -> IO.inspect(length(rows), label: "Rows received")
              {:error, ^ref, error} -> raise error
              _ -> :ok
            end)

            if {:done, ref} in events, do: client, else: read(client, ref)

          {:error, _client, reason, _events} ->
            raise reason
        end
    end
  end
end

{:ok, conn} = Mint.HTTP1.connect(:http, "localhost", 8123, mode: :active)
client = Ch.HTTP.new(conn)
request = Ch.HTTP.encode_request("SELECT number FROM numbers(100000)")
{:ok, client, ref} = Ch.HTTP.request(client, request)
client = Numbers.read(client, ref)
{:ok, _} = Ch.HTTP.close(client)
```

The example handles one request.
For concurrent requests, route each event by reference. Treat rows as partial
results until `{:done, ref}`. An HTTP error or incomplete row produces
`{:error, ref, exception}`. A transport failure can also return events
received before the failure. Unrelated messages return `:unknown`.

For raw bytes, use `Ch.HTTP.request(client, request, decode: false)`.
Custom formats such as CSV also produce `{:data, ref, bytes}` events.
Active requests accept complete bodies. The caller controls timeouts.

## Start a pool

Ch validates pool options at startup after running any configuration function.
The pool opens connections on demand. It uses `http://localhost:8123` by default.

```elixir
{:ok, pool} = Ch.start_link(url: "http://localhost:8123", database: "default")
```

Use `{Ch, name: MyPool, url: url}` under a supervisor. Supply credentials
through `:username` and `:password`. Keep credentials out of the URL.
You can override the database, credentials and settings for one request.
Explicit HTTP headers take precedence, regardless of case.

## Query ClickHouse

Pass a map of named SQL parameters. For a numbered placeholder such as
`{$0:UInt64}`, use `%{"$0" => 3}`. Parameters travel in the URL and count
towards proxy URL limits.

```elixir
{:ok, %Ch.Result{columns: ["number"], types: ["UInt64"], rows: [[0], [1], [2]]}} =
  Ch.query(pool, "SELECT number FROM numbers({limit:UInt64})", %{"limit" => 3})
```

Ch requests and decodes `RowBinaryWithNamesAndTypes` by default. To get the
original bytes, pass `decode: false` or request another format. Ch keeps raw
responses in `data` as iodata, including any compression.

```elixir
%Ch.Result{data: data} = Ch.query!(pool, "SELECT 42", %{}, format: "CSV")
"42\n" = IO.iodata_to_binary(data)
```

Use `Ch.query!/4` to raise on failure. For HTTP errors, `Ch.Error` includes
the status, headers and optional ClickHouse error code. Use
`Ch.Error.query_id/1` to find the request in ClickHouse logs.

The default timeout is 30 seconds. Pool checkout, connecting and reading the
response share one time budget. Ch replaces stale sockets before sending.
If a response is lost, the server may already have committed an insert.
Ch never retries a request once sending starts.

Use `Ch.validate_start_options/1` and `Ch.validate_query_options/1` to check
options explicitly. For mixed configuration, select the relevant keys with
`Ch.start_option_keys/0` or `Ch.query_option_keys/0`.

## Insert data

Pass the complete body as iodata. Include a newline between SQL and data.
Ch sends the bytes you supply without parsing SQL or adding a separator.

```elixir
Ch.query!(pool, "CREATE TABLE events (id UInt64, name String) ENGINE Memory")

sql = "INSERT INTO events FORMAT RowBinary"
rows = [[1, "Ada"], [2, "Lin"]]
types = ["UInt64", "String"]
encoded = Ch.RowBinary.encode_rows(rows, types)
Ch.query!(pool, [sql, ?\n, encoded])

header = Ch.RowBinary.encode_names_and_types(["id", "name"], types)
Ch.query!(pool, ["INSERT INTO events FORMAT RowBinaryWithNamesAndTypes\n", header, encoded])

Ch.query!(pool, ["INSERT INTO events FORMAT CSV\n", "3,Grace\n"])
```

Supply the full body up front. Pooled queries buffer the entire response.
For large inputs, keep each request within the memory available to the caller.

### JSON columns

The pool skips the version handshake. When using JSON columns on ClickHouse
24.10 or later, set the binary JSON format explicitly on the pool or query.

```elixir
settings = [
  input_format_binary_read_json_as_string: 1,
  output_format_binary_write_json_as_string: 1
]

{:ok, pool} = Ch.start_link(settings: settings)
Ch.query!(pool, "CREATE TABLE docs (payload JSON) ENGINE Memory")
data = Ch.RowBinary.encode_rows([[%{"name" => "Ada"}]], [:json])
Ch.query!(pool, ["INSERT INTO docs FORMAT RowBinary\n", data])
%Ch.Result{rows: [[%{"name" => "Ada"}]]} = Ch.query!(pool, "SELECT payload FROM docs")
```

For a `RowBinaryWithNamesAndTypes` insert, use the exact type name from
`DESCRIBE TABLE` when the JSON type includes options such as `SKIP`.

### Compression

To compress a request, compress the entire body and set `content-encoding`.
Ch decompresses gzip and Zstd for decoded results and HTTP error messages.
Zstd decoding requires OTP 28 or later.

```elixir
body = :zlib.gzip(["INSERT INTO events FORMAT CSV\n", "4,Ed\n"])
Ch.query!(pool, body, %{}, headers: [{"content-encoding", "gzip"}])

Ch.query!(pool, "SELECT * FROM events", %{},
  headers: [{"accept-encoding", "gzip"}],
  settings: [enable_http_compression: 1]
)
```

## Caveats

### NULL in RowBinary

You can insert `nil` into both nullable and non-nullable columns. Ch encodes it
as `NULL` for a nullable column and uses the type's default for a non-nullable
column, such as an empty string for `String`. This is the same behavior
documented by [ch-go](https://clickhouse.com/docs/en/integrations/go#nullable).

```elixir
{:ok, pid} = Ch.start_link()

Ch.query!(pid, """
CREATE TABLE ch_nulls (
  a UInt8 NULL,
  b UInt8 DEFAULT 10,
  c UInt8 NOT NULL
) ENGINE Memory
""")

types = ["Nullable(UInt8)", "UInt8", "UInt8"]
inserted_rows = [[nil, nil, nil]]
selected_rows = [[nil, 0, 0]]

%Ch.Result{num_rows: 1} =
  Ch.query!(pid, ["INSERT INTO ch_nulls(a, b, c) FORMAT RowBinary\n", Ch.RowBinary.encode_rows(inserted_rows, types)])

%Ch.Result{rows: ^selected_rows} =
  Ch.query!(pid, "SELECT * FROM ch_nulls")
```

The example stores `0` in `b` because that's the default for `UInt8`. To apply
the column's `DEFAULT 10`, make `b` nullable in the schema you pass to
[`input()`](https://clickhouse.com/docs/en/sql-reference/table-functions/input).

```elixir
sql = """
INSERT INTO ch_nulls
  SELECT * FROM input('a Nullable(UInt8), b Nullable(UInt8), c UInt8')
  FORMAT RowBinary\
"""

types = ["Nullable(UInt8)", "Nullable(UInt8)", "UInt8"]
Ch.query!(pid, [sql, ?\n, Ch.RowBinary.encode_rows(inserted_rows, types)])

%Ch.Result{rows: [[0], [10]]} =
  Ch.query!(pid, "SELECT b FROM ch_nulls ORDER BY b")
```

### UTF-8 in RowBinary

A ClickHouse [`String`](https://clickhouse.com/docs/en/sql-reference/data-types/string)
can hold arbitrary bytes. When Ch decodes the column, it replaces invalid UTF-8
sequences with `�` (U+FFFD), much like ClickHouse's
[`toValidUTF8` function](https://clickhouse.com/docs/en/sql-reference/functions/string-functions#tovalidutf8)
and [JSON format](https://clickhouse.com/docs/en/interfaces/formats#json).

```elixir
{:ok, pid} = Ch.start_link()

Ch.query!(pid, "CREATE TABLE ch_utf8(str String) ENGINE Memory")

bin = "\x61\xF0\x80\x80\x80b"
utf8 = "a�b"

%Ch.Result{num_rows: 1} =
  Ch.query!(pid, ["INSERT INTO ch_utf8(str) FORMAT RowBinary\n", Ch.RowBinary.encode_row([bin], ["String"])])

%Ch.Result{rows: [[^utf8]]} =
  Ch.query!(pid, "SELECT * FROM ch_utf8")

%Ch.Result{data: %{"data" => [[^utf8]]}} =
  pid
  |> Ch.query!("SELECT * FROM ch_utf8", %{}, format: "JSONCompact")
  |> Map.update!(:data, &Jason.decode!/1)
```

Use the `:binary` type to read the raw bytes and skip UTF-8 validation.

```elixir
%Ch.Result{data: bytes} = Ch.query!(pid, "SELECT * FROM ch_utf8", %{}, format: "RowBinary")
[[^bin]] = Ch.RowBinary.decode_rows(IO.iodata_to_binary(bytes), [:binary])
```

### Binary references in RowBinary

Decoded `FixedString` and raw `:binary` values can share the response buffer. A
single retained value can keep the entire buffer alive after you discard the
result.

If you keep one of these binaries in a cache or a long-lived process, copy it
with `:binary.copy/1`. Ch copies column and type names when it decodes the header.

### Timezones in RowBinary

Decoding non-UTC datetimes such as `DateTime('Asia/Taipei')` requires a
[timezone database](https://hexdocs.pm/elixir/DateTime.html#module-time-zone-database).
So does encoding a `NaiveDateTime` for a timezone-qualified type.

Ch interprets a naive value as local time in the type's timezone. An aware
`DateTime` keeps its Unix instant. If a naive local time falls within a
daylight-saving gap or overlap, encoding raises an error.

```elixir
Mix.install([:ch, :tz])

:ok = Calendar.put_time_zone_database(Tz.TimeZoneDatabase)

{:ok, pid} = Ch.start_link()

%Ch.Result{rows: [[~N[2023-04-25 17:45:09]]]} =
  Ch.query!(pid, "SELECT CAST(now() as DateTime)")

%Ch.Result{rows: [[~U[2023-04-25 17:45:11Z]]]} =
  Ch.query!(pid, "SELECT CAST(now() as DateTime('UTC'))")

%Ch.Result{rows: [[%DateTime{time_zone: "Asia/Taipei"} = taipei]]} =
  Ch.query!(pid, "SELECT CAST(now() as DateTime('Asia/Taipei'))")

"2023-04-26 01:45:12+08:00 CST Asia/Taipei" = to_string(taipei)
```

Timezone conversion can slow down encoding for non-UTC datetimes. The UTC and
Taipei values below represent the same instant, so they read back as the same
UTC timestamp.

```elixir
Mix.install([:ch, :tz])

:ok = Calendar.put_time_zone_database(Tz.TimeZoneDatabase)

{:ok, pid} = Ch.start_link()

Ch.query!(pid, "CREATE TABLE ch_datetimes(name String, datetime DateTime) ENGINE Memory")

naive = NaiveDateTime.utc_now()
utc = DateTime.utc_now()
taipei = DateTime.shift_zone!(utc, "Asia/Taipei")

rows = [["naive", naive], ["utc", utc], ["taipei", taipei]]

data = Ch.RowBinary.encode_rows(rows, ["String", "DateTime"])
Ch.query!(pid, ["INSERT INTO ch_datetimes(name, datetime) FORMAT RowBinary\n", data])

%Ch.Result{
  rows: [
    ["naive", ~U[2024-12-21 05:24:40Z]],
    ["utc", ~U[2024-12-21 05:24:40Z]],
    ["taipei", ~U[2024-12-21 05:24:40Z]]
  ]
} =
  Ch.query!(pid, "SELECT name, CAST(datetime as DateTime('UTC')) FROM ch_datetimes")
```
