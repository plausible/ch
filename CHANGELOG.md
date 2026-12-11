# Changelog

## Unreleased

- Read the ClickHouse query ID from an error response with `Ch.Error.query_id/1`. [#488](https://github.com/plausible/ch/pull/488)
- Query and stream I/O now use DBConnection's checkout deadline. [#485](https://github.com/plausible/ch/pull/485)
- Use `Ch.stream/4` for lazy inserts. Support for lazy insert bodies has been removed from `Ch.query/4` and `Ch.query!/4`. [#490](https://github.com/plausible/ch/pull/490)
- Append preencoded insert data to the SQL statement as iodata. Ch has removed the `:encode` option and support for passing raw insert payloads as query parameters. [#491](https://github.com/plausible/ch/pull/491)
- `RowBinaryWithNamesAndTypes` inserts now preserve `JSON(...)` type options in the header. [#308](https://github.com/plausible/ch/issues/308)
- Ch validates startup and query options. Invalid Ch options raise `ArgumentError`. [#481](https://github.com/plausible/ch/pull/481)

## 0.9.4 (2026-12-02)

- Ch retries a pooled query only if it detects a closed connection before sending the request. It returns an error if the query times out or if the connection closes while Ch is reading the response. [#483](https://github.com/plausible/ch/pull/483)
- Read the HTTP status and response headers from `Ch.Error`. [#477](https://github.com/plausible/ch/pull/477)
- When Ch decodes a `RowBinaryWithNamesAndTypes` response, `Ch.Result.types` holds the ClickHouse column type names. [#476](https://github.com/plausible/ch/pull/476)
- RowBinary encoding now includes the array-length byte for empty `Dynamic` arrays. Without it, ClickHouse rejected the value with `Serialization is not implemented for type Nothing`. [#474](https://github.com/plausible/ch/pull/474)
- If your project uses Ecto, Ch requires version 3.15. When casting a non-UTC `DateTime`, `Date` and `Date32` keep the local date. Timezone-less `DateTime` and `DateTime64` keep both the local date and time. [#475](https://github.com/plausible/ch/pull/475)

## 0.9.3 (2026-10-15)

- Ecto casts keep fractional seconds for `Time64` values. Ch applies the declared precision when it encodes the value as RowBinary. [#469](https://github.com/plausible/ch/pull/469)
- Pad small `DateTime64` query parameters. [#440](https://github.com/plausible/ch/pull/440)

## 0.9.2 (2026-08-17)

- Ch now decodes `JSON(...)` type names with options, including nested forms such as `Array(JSON(...))`. The old decoder could fail when a RowBinary response contained JSON values inside arrays or tuples. [#435](https://github.com/plausible/ch/pull/435)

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

> This release drops support for **Elixir 1.14**.

- fix Elixir 1.20 pin warnings https://github.com/plausible/ch/pull/293
- fix negative integer parsing in Enum8 and Enum16 types https://github.com/plausible/ch/pull/295

## 0.7.0 (2026-01-13)

- use `disconnect_and_retry` (added in DBConnection v2.9.0) instead of `disconnect` for connection errors https://github.com/plausible/ch/pull/292

## 0.6.2 (2026-01-03)

- Queries can use `multipart/form-data` to put the SQL and parameters in the request body. This helps when a long parameter list pushes the URL past a reverse proxy's length limit. [#290](https://github.com/plausible/ch/pull/290)

  Set `multipart: true` in the options for each `Ch.query/4` call that needs it. Pool-wide configuration was planned for a future release.

  ```elixir
  # Example usage
  Ch.query(pool, "SELECT {a:String}, {b:String}", %{"a" => "A", "b" => "B"}, multipart: true)
  ```

  Here is the raw HTTP request for that query.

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

## 0.6.1 (2025-12-04)

- handle disconnect during stream https://github.com/plausible/ch/pull/283

## 0.6.0 (2025-11-26)

- `Ch.stream/4` now decodes `RowBinaryWithNamesAndTypes` responses automatically. To keep receiving raw bytes, pass `decode: false` in the fourth argument. [#277](https://github.com/plausible/ch/pull/277)

  ```elixir
  # Before 0.6.0, this returned raw bytes.
  DBConnection.run(pool, fn conn ->
    conn
    |> Ch.stream("select number from numbers(10)")
    |> Enum.into([])
  end)

  # In 0.6.0, request raw bytes with decode: false.
  DBConnection.run(pool, fn conn ->
    conn
    |> Ch.stream("select number from numbers(10)", _params = %{}, decode: false)
    |> Enum.into([])
  end)
  ```

  Streams that explicitly request another format, such as `CSVWithNames`, still return raw bytes.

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
