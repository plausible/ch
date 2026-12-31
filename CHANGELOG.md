# Changelog

## Unreleased

- Use `Ch.HTTP.request/2` and `Ch.HTTP.stream/2` to receive column metadata and complete RowBinary rows as they arrive on an active Mint connection. Use `decode: false` for raw bytes.
- Use `Ch.HTTP.encode_request/3` and `Ch.HTTP.decode_response/4` with any HTTP client, or send the request over a caller-owned Mint connection with `Ch.HTTP.request/3`.
- **Breaking** — Validate pool options at startup after `:configure` runs. Query validation stays opt-in.
- **Breaking** — Replace DBConnection with a lazy NimblePool. Use `Ch.start_link(url: "http://localhost:8123")`. Connections open on the first request. Idle workers expire without a ping. DBConnection options, checkouts, transactions, `Ch.run`, `Ch.Query` and `Ch.Stream` are removed.
- **Breaking** — Pass SQL parameters as a map. Replace `Ch.query!(pool, "SELECT {$0:UInt8}", [1])` with `Ch.query!(pool, "SELECT {$0:UInt8}", %{"$0" => 1})`. Multipart requests are removed.
- **Breaking** — Supply complete request bodies. Replace `Ch.query!(pool, sql, rows, types: types)` with `Ch.query!(pool, [sql, ?\n, Ch.RowBinary.encode_rows(rows, types)])`. Encode any names-and-types header explicitly. Pooled streaming and lazy uploads are deferred.
- **Breaking** — Remove command detection, the `:command` option and result field. Decoded results keep columns, types and rows. For raw responses, read `result.data` and use `Ch.RowBinary.decode_rows/2` for headerless RowBinary.
- **Breaking** — Set `input_format_binary_read_json_as_string` and `output_format_binary_write_json_as_string` to 1 when using RowBinary JSON columns. Ch no longer probes the server version.
- Decompress gzip and Zstd for decoded results and errors. Raw responses retain their original bytes.
- Speed up RowBinary encoding for length prefixes that take 2 to 8 bytes. https://github.com/plausible/ch/pull/528
- Mark the option validation helpers and `Ch.Error.query_id/1` as introduced in v0.10.0. Remove `Ch.common_option/0`. Use `Ch.start_option/0` or `Ch.query_option/0` in typespecs. https://github.com/plausible/ch/pull/501
- Speed up RowBinary encoding for UInt64, Int64, Int128 and Int256. https://github.com/plausible/ch/pull/532

## 0.10.0 (2026-12-11)

- Read the ClickHouse query ID from an error response with `Ch.Error.query_id/1`. https://github.com/plausible/ch/pull/488

  ```elixir
  {:error, %Ch.Error{} = error} = Ch.query(pool, "SELECT missing_column")

  # before, you had to read the header manually
  case List.keyfind(error.headers || [], "x-clickhouse-query-id", 0) do
    {_, id} -> id
    nil -> nil
  end

  # after
  Ch.Error.query_id(error)
  ```

- Query and stream I/O now use DBConnection's checkout deadline. https://github.com/plausible/ch/pull/485

  When you check out a connection explicitly, set the timeout on the checkout.
  Queries and streams on that connection share its budget. https://github.com/plausible/ecto_ch/issues/266

  ```elixir
  # before, the receive timeout was set per query
  DBConnection.run(pool, fn conn ->
    Ch.query!(conn, "SELECT 1", [], timeout: to_timeout(second: 5))
  end)

  # after
  DBConnection.run(
    pool,
    fn conn -> Ch.query!(conn, "SELECT 1") end,
    timeout: to_timeout(second: 5)
  )
  ```

- Use `Ch.stream/4` for lazy inserts. Support for lazy insert bodies has been removed from `Ch.query/4` and `Ch.query!/4`. https://github.com/plausible/ch/pull/490

  ```elixir
  sql = "INSERT INTO events(id) FORMAT RowBinary"

  chunks =
    1..1_000
    |> Stream.map(&[&1])
    |> Stream.chunk_every(100)
    |> Stream.map(&Ch.RowBinary.encode_rows(&1, ["UInt64"]))

  # before, you could pass the lazy stream as the insert payload
  Ch.query!(pool, sql, chunks, encode: false)

  # after
  DBConnection.run(pool, fn conn ->
    Enum.into(chunks, Ch.stream(conn, [sql, ?\n]))
  end)
  ```

- Append preencoded insert data to the SQL statement as iodata. Ch has removed the `:encode` option and support for passing raw insert payloads as query parameters. https://github.com/plausible/ch/pull/491

  ```elixir
  sql = "INSERT INTO events(id) FORMAT RowBinary"
  data = Ch.RowBinary.encode_rows([[1], [2]], ["UInt64"])

  # before, you could pass the encoded data in the parameters argument
  Ch.query!(pool, sql, data, encode: false)

  # after
  Ch.query!(pool, [sql, ?\n, data])
  ```

- `RowBinaryWithNamesAndTypes` inserts now preserve `JSON(...)` type options in the header. https://github.com/plausible/ch/issues/308

  To send a header for a configured JSON column, use the exact type name from
  `DESCRIBE TABLE`.

  ```elixir
  rows = [[%{"event" => "signup"}]]
  json_type = Ch.Types.decode("JSON(max_dynamic_paths=16)")

  Ch.query!(pool, "INSERT INTO events(payload) FORMAT RowBinaryWithNamesAndTypes", rows,
    names: ["payload"],
    types: [json_type]
  )
  ```

- Opt in to validation with `Ch.validate_start_options/1` and `Ch.validate_query_options/1`. https://github.com/plausible/ch/pull/481 https://github.com/plausible/ch/pull/499

  Check Ch's options, then pass them through with the DBConnection and extra options.

  ```elixir
  start_opts = [hostname: "localhost", pool_size: 2]
  {ch_opts, rest} = Keyword.split(start_opts, Ch.start_option_keys())
  {db_opts, other_opts} = Keyword.split(rest, DBConnection.available_start_options())

  # NOTE: valid keys such as :debug and :spawn_opt can land here.
  if other_opts != [] do
    IO.warn("Startup option keys to review: #{inspect(Keyword.keys(other_opts))}", [])
  end

  {:ok, ch_opts} = Ch.validate_start_options(ch_opts)
  {:ok, pool} = Ch.start_link(ch_opts ++ db_opts ++ other_opts)

  query_opts = [decode: true, timeout: to_timeout(second: 5)]
  {ch_opts, rest} = Keyword.split(query_opts, Ch.query_option_keys())
  {db_opts, other_opts} = Keyword.split(rest, DBConnection.available_connection_options())

  # Valid checkout keys such as :caller can land here.
  if other_opts != [] do
    IO.warn("Query option keys to review: #{inspect(Keyword.keys(other_opts))}", [])
  end

  {:ok, ch_opts} = Ch.validate_query_options(ch_opts)
  Ch.query(pool, "SELECT 1", [], ch_opts ++ db_opts ++ other_opts)
  ```

## 0.9.4 (2026-12-02)

- Retry pooled queries only when a closed connection is detected before sending. Timeouts and connection closes while reading the response now return errors. https://github.com/plausible/ch/pull/483
- Expose HTTP status and response headers on `Ch.Error`. https://github.com/plausible/ch/pull/477
- Expose ClickHouse column type names in `Ch.Result.types` for decoded `RowBinaryWithNamesAndTypes` responses. https://github.com/plausible/ch/pull/476
- Fix RowBinary encoding of empty `Dynamic` arrays, which omitted the array-length byte and made ClickHouse reject the value (`Serialization is not implemented for type Nothing`). https://github.com/plausible/ch/pull/474
- Require Ecto 3.15 when Ecto is present. When casting a non-UTC `DateTime`, `Date` and `Date32` keep the local date, while timezone-less `DateTime` and `DateTime64` keep the local date and time. https://github.com/plausible/ch/pull/475

## 0.9.3 (2026-10-15)

- Preserve fractional seconds when Ecto casts `Time64` values; RowBinary encoding applies the declared precision. https://github.com/plausible/ch/pull/469
- Pad small DateTime64 query parameters https://github.com/plausible/ch/pull/440

## 0.9.2 (2026-08-17)

- Fix type decoding for option-bearing `JSON(...)`, including nested forms such as `Array(JSON(...))`. This could previously make RowBinary queries fail when ClickHouse returned arrays or tuples containing JSON values. https://github.com/plausible/ch/pull/435

## 0.9.1 (2026-08-11)

- Allow Ecto types to cast 128-bit and 256-bit integers from strings. https://github.com/plausible/ch/pull/422
- Fix `encode_param` for `DateTime` https://github.com/plausible/ch/pull/298
- Fix malformed pre-epoch fractional `DateTime` query parameter encoding. https://github.com/plausible/ch/pull/409
- Fix RowBinary `DateTime` encoding to reject timestamps outside the supported Unix timestamp range. https://github.com/plausible/ch/pull/419
- Fix RowBinary decimal encoding to reject values outside the signed storage range instead of silently wrapping. https://github.com/plausible/ch/pull/421
- Speed up RowBinary decoding for timezone-less `DateTime`/`DateTime64` and `Time64` values by constructing naive temporal values directly. https://github.com/plausible/ch/pull/398
- Allow RowBinary encoding for timezone-qualified `DateTime` and `DateTime64` values with non-UTC timezones. https://github.com/plausible/ch/pull/420
- Fix RowBinary tuple encoding re-normalizing nested types https://github.com/plausible/ch/pull/378
- Fix RowBinary `Variant` encoding producing invalid iodata for byte-sized and empty values. https://github.com/plausible/ch/pull/423
- Fix informational HTTP responses such as `100 Continue` crashing `Ch.query/4`. https://github.com/plausible/ch/pull/424
- Fix case-insensitive HTTP header precedence https://github.com/plausible/ch/pull/425
- Make `stream_data` available in the development environment so `mix format` can import its formatter configuration https://github.com/plausible/ch/pull/428

## 0.9.0 (2026-08-08)

- Fix `Time64` RowBinary encoding for precisions below microseconds. https://github.com/plausible/ch/pull/347
- Fix RowBinary integer encoders to reject out-of-range `Int16`/`UInt16` and wider values instead of silently wrapping, with added property coverage through 256-bit integer types. https://github.com/plausible/ch/pull/346
- Fix `Ch.Types.encode/1` to reject empty `Enum8` and `Enum16` mappings instead of producing invalid type strings. https://github.com/plausible/ch/pull/361
- use Ecto v3.14

## 0.8.3 (2026-05-12)

- use DBConnection v2.10 https://github.com/plausible/ch/pull/339

## 0.8.2 (2026-05-07)

- use scientific decimals rendering in params https://github.com/plausible/ch/pull/333

## 0.8.1 (2026-05-05)

- relax Decimal version requirement https://github.com/plausible/ch/pull/332

## 0.8.0 (2026-05-03)

- RowBinary: truncate NaiveDateTime resulting from DateTime64 https://github.com/plausible/ch/pull/297
- use gregorian seconds for naive datetime encoding in RowBinary (it's faster this way) https://github.com/plausible/ch/pull/311
- use `DateTime.to_unix/2` + `DateTime.to_naive/1` for naive datetime decoding in RowBinary https://github.com/plausible/ch/pull/313
- allow non-UTC timezones for DateTime64 RowBinary encoding https://github.com/plausible/ch/pull/315
- use gregorian days in RowBinary dates https://github.com/plausible/ch/pull/318
- fix `Ch.type/1` callback https://github.com/plausible/ch/pull/331

## 0.7.1 (2026-01-15)

> [!WARNING]
> This version drops Elixir v1.14 support

- fix Elixir 1.20 pin warnings https://github.com/plausible/ch/pull/293
- fix negative integer parsing in Enum8 and Enum16 types https://github.com/plausible/ch/pull/295

## 0.7.0 (2026-01-13)

- use `disconnect_and_retry` (added in DBConnection v2.9.0) instead of `disconnect` for connection errors https://github.com/plausible/ch/pull/292

## 0.6.2 (2026-01-03)

- added support for `multipart/form-data` in queries: https://github.com/plausible/ch/pull/290 -- which allows bypassing URL length limits sometimes imposed by reverse proxies when sending queries with many parameters.
  
  ⚠️ This is currently **opt-in** per query ⚠️
  
  Global support for the entire connection pool is planned for a future release.

  **Usage**
  
  Pass `multipart: true` in the options list for `Ch.query/4`

  ```elixir
  # Example usage
  Ch.query(pool, "SELECT {a:String}, {b:String}", %{"a" => "A", "b" => "B"}, multipart: true)
  ```

  <details>
  <summary>View raw request format reference</summary>

  ```http
  POST / HTTP/1.1
  content-length: 387
  host: localhost:8123
  user-agent: ch/0.6.2-dev
  x-clickhouse-format: RowBinaryWithNamesAndTypes
  content-type: multipart/form-data; boundary="ChFormBoundaryZZlfchKTcd8ToWjEvn66i3lAxNJ_T9dw"

  --ChFormBoundaryZZlfchKTcd8ToWjEvn66i3lAxNJ_T9dw
  content-disposition: form-data; name="param_a"

  A
  --ChFormBoundaryZZlfchKTcd8ToWjEvn66i3lAxNJ_T9dw
  content-disposition: form-data; name="param_b"

  B
  --ChFormBoundaryZZlfchKTcd8ToWjEvn66i3lAxNJ_T9dw
  content-disposition: form-data; name="query"

  select {a:String}, {b:String}
  --ChFormBoundaryZZlfchKTcd8ToWjEvn66i3lAxNJ_T9dw--
  ```

  </details>

## 0.6.1 (2025-12-04)

- handle disconnect during stream https://github.com/plausible/ch/pull/283

## 0.6.0 (2025-11-26)

- added **automatic decoding** to `Ch.stream/4` when using `RowBinaryWithNamesAndTypes` format: https://github.com/plausible/ch/pull/277.

    Previously, this function returned raw bytes.
  
    To **restore the previous behavior** (raw bytes/no automatic decoding), pass `decode: false` in the options (**fourth** argument).

    **Example of required change to preserve the previous behavior**

    ```elixir
    # before, no decoding by default
    DBConnection.run(pool, fn conn ->
      conn
      |> Ch.stream("select number from numbers(10)")
      |> Enum.into([])
    end)

    # after, to keep the same behaviour add `decode: false` option
    DBConnection.run(pool, fn conn ->
      conn
      |> Ch.stream("select number from numbers(10)", _params = %{}, decode: false)
      |> Enum.into([])
    end)
  ```

  Queries using other explicit formats like `CSVWithNames` are **unaffected** and can remain as they are.

  **Examples of unaffected queries**

  ```elixir
  DBConnection.run(pool, fn conn ->
    conn
    |> Ch.stream("select number from numbers(10) format CSVWithNames")
    |> Enum.into([])
  end)

  DBConnection.run(pool, fn conn ->
    conn
    |> Ch.stream("select number from numbers(10)", _params = %{}, format: "CSVWithNames")
    |> Enum.into([])
  end)
  ```

## 0.5.7 (2025-11-26)

- fix type decoding for strings containing newlines https://github.com/plausible/ch/pull/278

## 0.5.6 (2025-08-26)

- fix internal type ordering in Variant https://github.com/plausible/ch/pull/275

## 0.5.5 (2025-08-26)

- fix version check for adding JSON settings https://github.com/plausible/ch/pull/274

## 0.5.4 (2025-07-22)

- allow `nil` in params https://github.com/plausible/ch/pull/268

## 0.5.2 (2025-07-21)

- make Dynamic usable in Ecto schemas https://github.com/plausible/ch/pull/267

## 0.5.1 (2025-07-20)

- add partial [Dynamic](https://clickhouse.com/docs/sql-reference/data-types/dynamic) type support https://github.com/plausible/ch/pull/266

## 0.5.0 (2025-07-17)

- add [Time](https://clickhouse.com/docs/sql-reference/data-types/time) and [Time64](https://clickhouse.com/docs/sql-reference/data-types/time64) types support https://github.com/plausible/ch/pull/260
- add [Variant](https://clickhouse.com/docs/sql-reference/data-types/variant) type support https://github.com/plausible/ch/pull/263
- add [JSON](https://clickhouse.com/docs/sql-reference/data-types/newjson) type support https://github.com/plausible/ch/pull/262

## 0.4.1 (2025-07-07)

- fix column decoding when count exceeds 127 https://github.com/plausible/ch/pull/257

## 0.4.0 (2025-06-19)

- restrict to Ecto v3.13

## 0.3.4 (2025-07-07)

- fix column decoding when count exceeds 127 https://github.com/plausible/ch/pull/257

## 0.3.3 (2025-06-19)

- restrict to Ecto v3.12

## 0.3.2 (2025-02-25)

- fix type decoding when type name exceeds 127 bytes https://github.com/plausible/ch/pull/248

## 0.3.1 (2025-02-08)

- add column names to `%Ch.Result{}` https://github.com/plausible/ch/pull/243

## 0.3.0 (2025-02-03)

- gracefully handle `connection: closed` response from server https://github.com/plausible/ch/pull/211
- allow non-UTC `DateTime.t()` in query params https://github.com/plausible/ch/pull/223
- allow non-UTC `DateTime.t()` when encoding RowBinary https://github.com/plausible/ch/pull/225
- add `:types` to `query_option` typespec https://github.com/plausible/ch/pull/234
- handle missing `written_rows` in insert https://github.com/plausible/ch/pull/236

## 0.2.10 (2025-02-03)

- handle missing `written_rows` in insert https://github.com/plausible/ch/pull/236 (backported)

## 0.2.9 (2024-11-04)

- catch all errors in `connect/1` to avoid triggering Supervisor https://github.com/plausible/ch/pull/209

## 0.2.8 (2024-09-06)

- support named tuples https://github.com/plausible/ch/pull/197

## 0.2.7 (2024-08-15)

- raise on invalid UInt8 and Int8 when encoding RowBinary https://github.com/plausible/ch/pull/180
- adapt to Ecto v3.12 https://github.com/plausible/ch/pull/195

## 0.2.6 (2024-05-30)

- fix query encoding for datetimes where the microseconds value starts with zeroes `~U[****-**-** **:**:**.0*****]` https://github.com/plausible/ch/pull/175

## 0.2.5 (2024-03-05)

- add `:data` in `%Ch.Result{}` https://github.com/plausible/ch/pull/159
- duplicate `Ch.Result.data` in `Ch.Result.rows` for backwards compatibility https://github.com/plausible/ch/pull/160
- make `Ch.stream` emit `Ch.Result.t` instead of `Mint.Types.response` https://github.com/plausible/ch/pull/161
- make `Ch.stream` collectable https://github.com/plausible/ch/pull/162

## 0.2.4 (2024-01-29)

- use `ch-#{version}` as user-agent https://github.com/plausible/ch/pull/154
- fix query string escaping for `\t`, `\\`, and `\n` https://github.com/plausible/ch/pull/155

## 0.2.3 (2024-01-29)

- fix socket leak on failed handshake https://github.com/plausible/ch/pull/153

## 0.2.2 (2023-12-23)

- fix query encoding for datetimes with zeroed microseconds `~U[****-**-** **:**:**.000000]` https://github.com/plausible/ch/pull/138

## 0.2.1 (2023-08-22)

- fix array casts with `Ch` subtype https://github.com/plausible/ch/pull/118

## 0.2.0 (2023-07-28)

- move loading and dumping from `Ch` type to the adapter https://github.com/plausible/ch/pull/112

## 0.1.14 (2023-05-24)

- simplify types, again...

## 0.1.13 (2023-05-24)

- refactor types in `Ch.RowBinary` https://github.com/plausible/ch/pull/88

## 0.1.12 (2023-05-24)

- replace `{:raw, data}` with `encode: false` option, add `:decode` option https://github.com/plausible/ch/pull/42

## 0.1.11 (2023-05-19)

- improve Enum error message invalid values during encoding: https://github.com/plausible/ch/pull/85
- fix `\t` and `\n` in query params https://github.com/plausible/ch/pull/86

## 0.1.10 (2023-05-05)

- support `:raw` option in `Ch` type https://github.com/plausible/ch/pull/84

## 0.1.9 (2023-05-02)

- relax deps versions

## 0.1.8 (2023-05-01)

- fix varint encoding

## 0.1.7 (2023-04-24)

- support RowBinaryWithNamesAndTypes

## 0.1.6 (2023-04-24)

- add Map(K,V) support in Ch Ecto type

## 0.1.5 (2023-04-23)

- fix query param encoding like Array(Date)
- add more types support in Ch Ecto type: tuples, ipv4, ipv6, geo

## 0.1.4 (2023-04-23)

- actually support negative `Enum` values

## 0.1.3 (2023-04-23)

- support negative `Enum` values, fix `Enum16` encoding

## 0.1.2 (2023-04-23)

- support `Enum8` and `Enum16` encoding

## 0.1.1 (2023-04-23)

- cleanup published docs
