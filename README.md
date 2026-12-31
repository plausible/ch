# Ch

[![Documentation badge](https://img.shields.io/badge/Documentation-ff69b4)](https://hexdocs.pm/ch)
[![Hex.pm badge](https://img.shields.io/badge/Package%20on%20hex.pm-informational)](https://hex.pm/packages/ch)

Ch is an Elixir HTTP client for [ClickHouse](https://clickhouse.com). It reads and
writes RowBinary, supports native query parameters, and lets you override
ClickHouse settings for a single query.

Ch also powers the [Ecto ClickHouse adapter](https://github.com/plausible/ecto_ch).

## Installation

Add `:ch` to your Mix dependencies.

```elixir
defp deps do
  [
    {:ch, "~> 0.10.0"}
  ]
end
```

## Usage

### Start a connection pool

This example starts a pool with the usual local settings. For more pool options,
see [DBConnection](https://github.com/elixir-ecto/db_connection).

```elixir
defaults = [
  scheme: "http",
  hostname: "localhost",
  port: 8123,
  database: "default",
  settings: [],
  pool_size: 1,
  timeout: to_timeout(second: 15)
]

{:ok, pid} = Ch.start_link(defaults)
```

> The official Docker images restrict network access for the `default` user
> starting with ClickHouse 25.1.3.23. See the [Docker image change](https://github.com/ClickHouse/ClickHouse/pull/75259).

### Select rows

Pass positional parameters as a list or named parameters as a map. ClickHouse
gets the type from the placeholder, such as `UInt8` in the examples below.

```elixir
{:ok, pid} = Ch.start_link()

{:ok, %Ch.Result{rows: [[0], [1], [2]]}} =
  Ch.query(pid, "SELECT * FROM system.numbers LIMIT 3")

{:ok, %Ch.Result{rows: [[0], [1], [2]]}} =
  Ch.query(pid, "SELECT * FROM system.numbers LIMIT {$0:UInt8}", [3])

{:ok, %Ch.Result{rows: [[0], [1], [2]]}} =
  Ch.query(pid, "SELECT * FROM system.numbers LIMIT {limit:UInt8}", %{"limit" => 3})
```

Ch sends a `%NaiveDateTime{}` parameter as text. ClickHouse interprets it in the
column's timezone or falls back to the server's timezone. A `%DateTime{}` goes
over as a Unix timestamp, which ClickHouse treats as UTC.

### Validate options

Validation is opt-in. Both validators return `{:ok, validated_options}` or
`{:error, %ArgumentError{}}`. Check Ch's startup options before opening the
pool. You can warn about keys outside the two helpers and still pass them
through to the pool.

```elixir
start_opts = [hostname: "localhost", pool_size: 2]
{ch_opts, rest} = Keyword.split(start_opts, Ch.start_option_keys())
{db_opts, other_opts} = Keyword.split(rest, DBConnection.available_start_options())

# Valid keys such as :debug, :spawn_opt, :max_lifetime, and :shutdown can land here.
if other_opts != [] do
  IO.warn("Startup option keys to review: #{inspect(Keyword.keys(other_opts))}", [])
end

{:ok, ch_opts} = Ch.validate_start_options(ch_opts)
{:ok, pool} = Ch.start_link(ch_opts ++ db_opts ++ other_opts)
```

Do the same before running a query. Keep DBConnection's `:timeout` and any
pool-specific options in the list you pass to Ch.

```elixir
query_opts = [settings: [max_threads: 2], timeout: to_timeout(second: 5)]
{ch_opts, rest} = Keyword.split(query_opts, Ch.query_option_keys())
{db_opts, other_opts} = Keyword.split(rest, DBConnection.available_connection_options())

# Valid keys such as :caller and :checkout_retries can land here.
if other_opts != [] do
  IO.warn("Query option keys to review: #{inspect(Keyword.keys(other_opts))}", [])
end

{:ok, ch_opts} = Ch.validate_query_options(ch_opts)

{:ok, %Ch.Result{rows: [[1]]}} =
  Ch.query(pool, "SELECT 1", [], ch_opts ++ db_opts ++ other_opts)
```

### Select rows in a custom format

Choose the response format with `:format`. With `JSONCompact`, Ch puts the JSON
in `rows` as iodata, ready to pass to Jason. See the [ClickHouse formats reference](https://clickhouse.com/docs/en/interfaces/formats).

```elixir
%Ch.Result{rows: json} =
  Ch.query!(pid, "SELECT * FROM system.numbers LIMIT 3", [], format: "JSONCompact")

%{"data" => [[0], [1], [2]]} = Jason.decode!(json)
```

> Since **ClickHouse 26.8**, the `X-ClickHouse-Format` header takes precedence over a
> `FORMAT` clause when ClickHouse chooses the response format. For selects
> without explicit column types, Ch defaults to `RowBinaryWithNamesAndTypes`.
> Set `:format` to request a different response format. ClickHouse still reads
> the input format from `INSERT ... FORMAT ...`. See the [ClickHouse change](https://github.com/ClickHouse/ClickHouse/pull/105249).

### Send large parameter lists through a reverse proxy

A long parameter list can push the request URL past a reverse proxy's length
limit and trigger a `414 Request-URI Too Large` error. Set `multipart: true` to
send the SQL and parameters in the request body.

```elixir
{:ok, pid} = Ch.start_link()

%Ch.Result{rows: [[[1, 2, 3 | _rest]]]} =
  Ch.query!(pid, "SELECT {ids:Array(UInt64)}", %{"ids" => Enum.to_list(1..10_000)}, multipart: true)
```

> Multipart support arrived in `v0.6.2`. Set `multipart: true` on each query
> that needs it. Pool-wide configuration is planned for a future release.

### Insert rows

An `INSERT` can take literal values, bind query parameters, or read its input
from a `SELECT`.

```elixir
{:ok, pid} = Ch.start_link()

Ch.query!(pid, "CREATE TABLE IF NOT EXISTS ch_demo(id UInt64) ENGINE Null")

%Ch.Result{num_rows: 2} =
  Ch.query!(pid, "INSERT INTO ch_demo(id) VALUES (0), (1)")

%Ch.Result{num_rows: 2} =
  Ch.query!(pid, "INSERT INTO ch_demo(id) VALUES ({$0:UInt8}), ({$1:UInt32})", [0, 1])

%Ch.Result{num_rows: 2} =
  Ch.query!(pid, "INSERT INTO ch_demo(id) VALUES ({a:UInt16}), ({b:UInt64})", %{"a" => 0, "b" => 1})

%Ch.Result{num_rows: 2} =
  Ch.query!(pid, "INSERT INTO ch_demo(id) SELECT number FROM system.numbers LIMIT {limit:UInt8}", %{"limit" => 2})
```

### Insert rows as RowBinary

Use `FORMAT RowBinary` to send rows in binary form. Pass `:types` and Ch will
encode the values for you. See the [RowBinary format reference](https://clickhouse.com/docs/en/interfaces/formats/RowBinary).

```elixir
{:ok, pid} = Ch.start_link()

Ch.query!(pid, "CREATE TABLE IF NOT EXISTS ch_demo(id UInt64) ENGINE Null")

types = ["UInt64"]
# or
types = [Ch.Types.u64()]
# or
types = [:u64]

%Ch.Result{num_rows: 2} =
  Ch.query!(pid, "INSERT INTO ch_demo(id) FORMAT RowBinary", [[0], [1]], types: types)
```

If you've already encoded the rows, append the data after the SQL and a newline.
Pass the whole list as the statement, as in
`["INSERT INTO ch_demo(id) FORMAT RowBinary\n", data]`.

Supply both `:names` and `:types` to include column metadata in the insert
header. ClickHouse can use that metadata to check the incoming types. See the
[RowBinaryWithNamesAndTypes format reference](https://clickhouse.com/docs/en/interfaces/formats/RowBinaryWithNamesAndTypes).

```elixir
sql = "INSERT INTO ch_demo FORMAT RowBinaryWithNamesAndTypes"
opts = [names: ["id"], types: ["UInt64"]]
rows = [[0], [1]]

%Ch.Result{num_rows: 2} = Ch.query!(pid, sql, rows, opts)
```

### Read and insert JSON columns

Pass Elixir maps for JSON columns. With `FORMAT RowBinary`, use `:json` in the
`:types` list. For `RowBinaryWithNamesAndTypes`, the type name in the insert
header must match the column's type exactly, including the order of its options.
Run `DESCRIBE TABLE` to get the name ClickHouse expects.

```console
$ clickhouse-client

:) CREATE TABLE ch_json_demo (payload JSON(SKIP debug, user.id UInt64, max_dynamic_paths = 16, request Tuple(method String, status UInt16))) ENGINE = Memory;

Ok.

:) DESCRIBE TABLE ch_json_demo FORMAT Vertical;

Row 1:
──────
name:               payload
type:               JSON(max_dynamic_paths=16, request Tuple(method String, status UInt16), `user.id` UInt64, SKIP debug)
...
```

Copy the `type` value from the output and decode it once with
`Ch.Types.decode/1`. You can reuse the decoded type across inserts.

```elixir
{:ok, pid} = Ch.start_link()

payload_type =
  Ch.Types.decode(
    "JSON(max_dynamic_paths=16, request Tuple(method String, status UInt16), `user.id` UInt64, SKIP debug)"
  )

payload = %{
  "user" => %{"id" => 42},
  "request" => %{"method" => "POST", "status" => 201},
  "action" => "signup",
  "debug" => true
}

%Ch.Result{num_rows: 1} =
  Ch.query!(pid, "INSERT INTO ch_json_demo FORMAT RowBinaryWithNamesAndTypes", [[payload]],
    names: ["payload"],
    types: [payload_type]
  )

stored_payload = Map.delete(payload, "debug")
%Ch.Result{rows: [[^stored_payload]]} = Ch.query!(pid, "SELECT payload FROM ch_json_demo")
```

Use the same type name when you declare the field in an `ecto_ch` schema.

```elixir
field :payload, Ch,
  type: "JSON(max_dynamic_paths=16, request Tuple(method String, status UInt16), `user.id` UInt64, SKIP debug)"
```

### Insert rows in a custom format

Name the input format in the SQL, then append a newline and the data you've
encoded. The example below sends two CSV rows. See the [ClickHouse formats reference](https://clickhouse.com/docs/en/interfaces/formats).

```elixir
{:ok, pid} = Ch.start_link()

Ch.query!(pid, "CREATE TABLE IF NOT EXISTS ch_demo(id UInt64) ENGINE Null")

csv = [0, 1] |> Enum.map(&to_string/1) |> Enum.intersperse(?\n)

%Ch.Result{num_rows: 2} =
  Ch.query!(pid, ["INSERT INTO ch_demo(id) FORMAT CSV\n", csv])
```

### Stream a chunked RowBinary insert

Use `Ch.stream` inside `DBConnection.run/2` for lazy inserts. The stream sends
each encoded batch as it becomes available, using one HTTP request with
`Transfer-Encoding: chunked`.

```elixir
{:ok, pid} = Ch.start_link()

Ch.query!(pid, "CREATE TABLE IF NOT EXISTS ch_demo(id UInt64) ENGINE Null")

:ok =
  DBConnection.run(pid, fn conn ->
    insert = Ch.stream(conn, "INSERT INTO ch_demo(id) FORMAT RowBinary\n")

    Stream.repeatedly(fn -> [:rand.uniform(100)] end)
    |> Stream.chunk_every(100)
    |> Stream.map(&Ch.RowBinary.encode_rows(&1, ["UInt64"]))
    |> Stream.take(10)
    |> Stream.into(insert)
    |> Stream.run()
  end)
```

### Query with custom settings

Pass `:settings` to override the connection's defaults for a single query.
See the [ClickHouse settings reference](https://clickhouse.com/docs/en/operations/settings/settings).

```elixir
{:ok, pid} = Ch.start_link()

settings = [async_insert: 1]

%Ch.Result{rows: [["async_insert", "Bool", "0"]]} =
  Ch.query!(pid, "SHOW SETTINGS LIKE 'async_insert'")

%Ch.Result{rows: [["async_insert", "Bool", "1"]]} =
  Ch.query!(pid, "SHOW SETTINGS LIKE 'async_insert'", [], settings: settings)
```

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
  Ch.query!(pid, "INSERT INTO ch_nulls(a, b, c) FORMAT RowBinary", inserted_rows, types: types)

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

Ch.query!(pid, sql, inserted_rows, types: ["Nullable(UInt8)", "Nullable(UInt8)", "UInt8"])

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
  Ch.query!(pid, "INSERT INTO ch_utf8(str) FORMAT RowBinary", [[bin]], types: ["String"])

%Ch.Result{rows: [[^utf8]]} =
  Ch.query!(pid, "SELECT * FROM ch_utf8")

%Ch.Result{rows: %{"data" => [[^utf8]]}} =
  pid
  |> Ch.query!("SELECT * FROM ch_utf8", [], format: "JSONCompact")
  |> Map.update!(:rows, &Jason.decode!/1)
```

Use the `:binary` type to read the raw bytes and skip UTF-8 validation.

```elixir
%Ch.Result{rows: [[^bin]]} =
  Ch.query!(pid, "SELECT * FROM ch_utf8", [], types: [:binary])
```

### Binary references in RowBinary

Decoded `FixedString` and raw `:binary` values can share the response buffer. A
single retained value can keep the entire buffer alive after you discard the
result or stream chunk.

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

Ch.query!(pid, "INSERT INTO ch_datetimes(name, datetime) FORMAT RowBinary", rows, types: ["String", "DateTime"])

%Ch.Result{
  rows: [
    ["naive", ~U[2024-12-21 05:24:40Z]],
    ["utc", ~U[2024-12-21 05:24:40Z]],
    ["taipei", ~U[2024-12-21 05:24:40Z]]
  ]
} =
  Ch.query!(pid, "SELECT name, CAST(datetime as DateTime('UTC')) FROM ch_datetimes")
```
