Code.require_file("load.exs", __DIR__)

defmodule LogBench do
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.{Ingester, QueryTemplates}
  alias Logflare.Bench.{ClickHousePipelineData, ClickHouseProcessorRowBinary}
  alias Logflare.Backends.IngestEventQueue
  alias Logflare.Mapper
  alias ClickHousePipelineData, as: Data
  alias ClickHouseProcessorRowBinary, as: Processor

  @settings [async_insert: 0, max_execution_time: 10]
  @workers 6
  @chunk 1000
  @attrs {:map, :string, :string}
  # The mapper returns nanoseconds as an integer. DateTime64(9) stores these as Int64.
  @types [
    :uuid,
    :string,
    :string,
    :string,
    :string,
    :string,
    :u8,
    :string,
    :u8,
    :string,
    :string,
    :string,
    :string,
    :string,
    :string,
    @attrs,
    @attrs,
    @attrs,
    :uuid,
    {:nullable, {:datetime64, 6}},
    :i64
  ]

  defp project(e) do
    b = e.body

    [
      e.id,
      Atom.to_string(e.source_uuid),
      e.source_name,
      b["project"],
      b["trace_id"],
      b["span_id"],
      b["trace_flags"],
      b["severity_text"],
      b["severity_number"],
      b["service_name"],
      b["event_message"],
      b["scope_name"],
      b["scope_version"],
      b["scope_schema_url"],
      b["resource_schema_url"],
      b["resource_attributes"],
      b["scope_attributes"],
      b["log_attributes"],
      b["mapping_config_id"],
      e.ingested_at,
      b["timestamp"]
    ]
  end

  defp mapped(event, compiled, id) do
    body = Mapper.map(event.body, compiled)

    body =
      case body["severity_number_alt"] do
        n when n in 1..24 -> %{body | "severity_number" => n}
        _ -> body
      end

    %{event | body: Map.put(body, "mapping_config_id", id)}
  end

  defp ch_rows(pairs, compiled, id) do
    pairs
    |> Enum.chunk_every(@chunk)
    |> Task.async_stream(
      fn chunk ->
        for {key, tid} <- chunk do
          IngestEventQueue.lookup_event(tid, key)
          |> mapped(compiled, id)
          |> project()
          |> Ch.RowBinary.encode_row(@types)
          |> IO.iodata_to_binary()
        end
      end,
      max_concurrency: @workers,
      ordered: true,
      timeout: :infinity
    )
    |> Enum.flat_map(fn {:ok, rows} -> rows end)
  end

  defp ch_post(c, body, encoding) do
    headers = [{"content-type", "application/octet-stream"}]
    headers = if encoding, do: [{"content-encoding", encoding} | headers], else: headers

    Ch.query!(c.ch, body, [],
      command: :insert,
      headers: headers,
      settings: [query: c.sql, low_cardinality_allow_in_native_format: 0] ++ @settings,
      timeout: 30_000
    )

    :ok
  end

  defp lf_post(c, gzip), do: Ingester.insert_compressed(c.lf, c.table, :log, gzip, @settings)
  defp zstd(rows), do: :zstd.compress(rows, %{compressionLevel: 1}) |> IO.iodata_to_binary()

  # The upstream fixture uses predictable counters. Test the same shape with
  # independent high-cardinality identifiers. Only synthetic test data.
  defp events(n, "ids_" <> _) do
    :rand.seed(:exsss, {31, 29, 17})

    for e <- Data.batch(:log, n, :realistic) do
      b = e.body
      b = %{b | "trace_id" => hex(16), "span_id" => hex(8)}
      b = put_in(b, ["log_attributes", "request.id"], hex(16))
      %{e | id: Ecto.UUID.cast!(:rand.bytes(16)), body: b}
    end
  end

  defp events(n, _), do: Data.batch(:log, n, :realistic)
  defp hex(n), do: Base.encode16(:rand.bytes(n), case: :lower)

  defp ch_sizes(rows, plain, n) do
    ^plain = IO.iodata_length(rows)
    gzip = byte_size(Processor.compress_rows(rows))
    IO.puts("ch_bytes,#{n},#{plain},#{gzip},#{byte_size(zstd(rows))}")
  end

  defp run_cases(c, n, trials, mode) do
    {compiled, id} = Data.compiled(:log)
    {fused, ^id} = Data.compiled_output(:log)
    uuid = Ingester.encode_mapping_config_id(id)
    events = events(n, mode)
    tid = Data.setup_processing_ets(events)
    pairs = Enum.map(events, &{&1.id, tid})
    lf = fn -> Processor.encode_rows(pairs, fused, uuid, @workers, @chunk) end
    ch = fn -> ch_rows(pairs, compiled, id) end
    rows = lf.()
    gzip = Processor.compress_rows(rows)
    plain = IO.iodata_length(rows)
    compressed = byte_size(zstd(rows))
    IO.puts("bytes,#{n},#{plain},#{byte_size(gzip)},#{compressed}")
    ch_sizes(ch.(), plain, n)
    :ok = lf_post(c, gzip)
    expected = verify(c, n)
    IO.puts("reference,#{n},#{expected}")
    # The same ETS inputs and six-worker schedule for both mapping paths.
    base = [
      {:insert, :lf_gzip, fn -> lf_post(c, Processor.compress_rows(lf.())) end},
      {:insert, :ch_gzip, fn -> ch_post(c, Processor.compress_rows(ch.()), "gzip") end},
      {:insert, :ch_plain, fn -> ch_post(c, ch.(), nil) end},
      {:insert, :ch_zstd, fn -> ch_post(c, zstd(ch.()), "zstd") end},
      {:insert, :fused_ch_zstd, fn -> ch_post(c, zstd(lf.()), "zstd") end}
    ]

    direct = [
      {:map_encode, :lf, lf},
      {:map_encode, :ch, ch},
      {:compress, :gzip, fn -> Processor.compress_rows(rows) end},
      {:compress, :gzip_batch, fn -> :zlib.gzip(rows) end},
      {:compress, :zstd, fn -> zstd(rows) end},
      {:post, :lf_gzip, fn -> lf_post(c, gzip) end},
      {:post, :ch_gzip, fn -> ch_post(c, gzip, "gzip") end},
      {:post, :ch_plain, fn -> ch_post(c, rows, nil) end},
      {:insert, :fused_ch_plain, fn -> ch_post(c, lf.(), nil) end},
      {:insert, :fused_ch_gzip, fn -> ch_post(c, Processor.compress_rows(lf.()), "gzip") end}
    ]

    cases = if mode == "direct", do: base ++ direct, else: base
    measure(c, n, expected, trials, cases)
    :ets.delete(tid)

    if mode == "direct" and n <= 10_000 do
      prepared = Enum.map(events, &mapped(&1, compiled, id))
      encode = fn -> Ch.RowBinary.encode_rows(Enum.map(prepared, &project/1), @types) end

      measure(c, n, expected, trials, [
        {:encode, :lf, fn -> IO.iodata_to_binary(Ingester.encode_batch(prepared, :log)) end},
        {:encode, :ch, fn -> IO.iodata_to_binary(encode.()) end},
        {:mapped_insert, :lf_gzip,
         fn -> Ingester.insert(c.lf, c.table, prepared, :log, @settings) end},
        {:mapped_insert, :ch_gzip, fn -> ch_post(c, :zlib.gzip(encode.()), "gzip") end},
        {:mapped_insert, :ch_plain, fn -> ch_post(c, encode.(), nil) end}
      ])
    end
  end

  defp measure(c, n, expected, trials, cases) do
    for round <- 0..trials, {stage, name, fun} <- Enum.shuffle(cases) do
      insert? = stage in [:post, :insert, :mapped_insert]

      duration =
        Task.Supervisor.async_nolink(LogBench.Workers, fn ->
          :erlang.garbage_collect()
          {us, result} = :timer.tc(fun)
          if insert?, do: :ok = result
          us
        end)
        |> Task.await(:infinity)

      if insert?, do: ^expected = verify(c, n)
      IO.puts("sample,#{n},#{stage},#{name},#{round},#{duration}")
    end
  end

  defp verify(c, n) do
    fields =
      Enum.map_join(Ingester.columns_for_type(:log), ",", fn
        name when name in ["resource_attributes", "scope_attributes", "log_attributes"] ->
          "mapSort(#{name})"

        name ->
          name
      end)

    sql = "SELECT count(), sum(cityHash64(tuple(#{fields}))) FROM #{c.table}"
    [[^n, checksum]] = Ch.query!(c.admin, sql, [], timeout: 30_000).rows
    Ch.query!(c.admin, "TRUNCATE TABLE #{c.table} SYNC", [], timeout: 30_000)
    checksum
  end

  def prepared do
    {config, id} = Data.compiled(:log)
    Enum.map(Data.batch(:log, 10_000, :realistic), &mapped(&1, config, id))
  end

  def main do
    [mode, n, trials] = System.argv()
    true = mode in ["direct", "link", "ids_direct", "ids_link"]
    server = System.fetch_env!("CH_HOST")

    {host, port} =
      case String.replace_prefix(mode, "ids_", "") do
        "direct" -> {server, 8123}
        "link" -> {"127.0.0.1", System.fetch_env!("CH_PROXY_PORT") |> String.to_integer()}
      end

    {:ok, _} = Task.Supervisor.start_link(name: LogBench.Workers)
    {:ok, admin} = Ch.start_link(hostname: server, port: 8123, pool_size: 1)
    {:ok, ch} = Ch.start_link(hostname: host, port: port, pool_size: 1)
    lf = LogflareWriter.start(host) |> Keyword.merge(url: "http://#{host}:#{port}", port: port)
    [[version, "UTC"]] = Ch.query!(admin, "SELECT version(), timezone()").rows
    :rand.seed(:exsss, {11, 23, 71})
    table = "ch_logbench_" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
    cols = Enum.join(Ingester.columns_for_type(:log), ", ")
    sql = "INSERT INTO default.#{table} (#{cols}) FORMAT RowBinary"
    c = %{admin: admin, ch: ch, lf: lf, table: table, sql: sql}
    IO.puts("run,#{mode},#{n},#{trials},#{version},#{System.version()},#{System.otp_release()}")
    ddl = QueryTemplates.create_logs_table_statement(table, engine: "MergeTree", ttl_days: nil)
    IO.puts("scratch,#{table}")
    Ch.query!(admin, String.replace(ddl, "IF NOT EXISTS ", ""))

    try do
      run_cases(c, String.to_integer(n), String.to_integer(trials), mode)
    after
      Ch.query!(admin, "DROP TABLE #{table} SYNC", [], timeout: 30_000)
      IO.puts("dropped,#{table}")
    end
  end
end

case System.argv() do
  ["prefix"] -> Code.require_file("prefix.exs", __DIR__)
  _ -> LogBench.main()
end
