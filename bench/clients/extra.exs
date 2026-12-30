# The upstream Ingester pattern-matches these structs in unrelated application
# entry points. The benchmark uses its keyword-options insert_compressed/5.
defmodule Logflare.Backends.Backend do
  defstruct [:config]
end

defmodule Logflare.LogEvent do
  defstruct [:event_type, :id, :body, :source_uuid, :source_name, :ingested_at, :day_bucket]
end

for mod <-
      ~w(guards encoding_utils endpoint_utils finch_pool_timeout_normalizer query_templates row_binary_encoder ingester) do
  Code.require_file("logflare/#{mod}.ex", __DIR__)
end

defmodule LogflareWriter do
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.Ingester
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.RowBinaryEncoder, as: RB

  def start(host) do
    {:ok, _} =
      Finch.start_link(
        name: Logflare.FinchClickHouseIngest,
        pools: %{default: [size: 1, protocols: [:http1]]}
      )

    [url: "http://#{host}:8123", port: 8123, database: "default"]
  end

  # Logflare normally encodes one of its own log, metric or trace schemas.
  # Supply the same seven columns and SQL as the other clients instead.
  def encode(rows) do
    Enum.map(rows, fn r ->
      [
        RB.uint64(r.id),
        RB.uint32(r.user_id),
        RB.string(r.event_type),
        RB.datetime(r.timestamp),
        RB.float64(r.value),
        RB.int64(r.count),
        RB.string(r.metadata)
      ]
    end)
  end

  def write(conn, table, rows) do
    body = :zlib.gzip(encode(rows))

    Ingester.insert_compressed(conn, table, :log, body,
      query: "INSERT INTO default.#{table} FORMAT RowBinary",
      async_insert: 0
    )
  end
end

defmodule ExplorerClient do
  alias Explorer.DataFrame, as: DF

  def new(host) do
    ReqCH.new(
      base_url: "http://#{host}:8123",
      database: "default",
      retry: false,
      receive_timeout: 120_000
    )
  end

  def read(req, sql) do
    %Req.Response{status: 200, body: %DF{} = df} = ReqCH.query!(req, sql, [], format: :explorer)
    df
  end

  def rows(df) do
    Enum.map(DF.to_rows(df), fn row ->
      case row do
        %{"timestamp" => %DateTime{} = t} ->
          %{row | "timestamp" => DateTime.from_unix!(DateTime.to_unix(t))}

        %{"timestamp" => %NaiveDateTime{} = t} ->
          %{row | "timestamp" => DateTime.from_naive!(t, "Etc/UTC")}

        _ ->
          row
      end
    end)
  end

  def write(req, table, rows) do
    data = rows |> DF.new() |> DF.dump_parquet!()
    sql = "INSERT INTO #{table} SETTINGS async_insert=0 FORMAT Parquet\n"
    %Req.Response{status: 200} = ReqCH.query!(req, sql <> data)
    :ok
  end
end

# Fixture-specific prototype inspired by #187. This is not a generic codec.
defmodule ChNext do
  @months (for year <- 2000..2030, month <- 1..12 do
             Date.diff(Date.new!(year, month, 1), ~D[1970-01-01]) * 86_400
           end)
          |> List.to_tuple()

  defp date(%DateTime{
         year: y,
         month: m,
         day: d,
         hour: h,
         minute: min,
         second: s,
         utc_offset: 0,
         std_offset: 0,
         calendar: Calendar.ISO
       })
       when y in 2000..2030 do
    elem(@months, (y - 2000) * 12 + m - 1) + (d - 1) * 86400 + h * 3600 + min * 60 + s
  end

  defp date(dt), do: DateTime.to_unix(dt)

  # Only valid for these generated rows. Numeric ranges and short string lengths are known.
  def encode(rows) do
    Enum.reduce(rows, <<>>, fn %{
                                 id: id,
                                 user_id: uid,
                                 event_type: ev,
                                 timestamp: t,
                                 value: v,
                                 count: c,
                                 metadata: meta
                               },
                               acc ->
      true = byte_size(ev) < 128 and byte_size(meta) < 128
      seconds = date(t)

      <<acc::binary, id::64-little, uid::32-little, byte_size(ev), ev::binary, seconds::32-little,
        v::float-little-64, c::signed-little-64, byte_size(meta), meta::binary>>
    end)
  end
end
