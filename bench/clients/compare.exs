Code.require_file("natch/bench/helpers.ex")
Code.require_file("extra.exs")

defmodule Compare do
  alias Bench.Helpers
  @opts [timeout: 120_000]
  @suite System.get_env("BENCH_SUITE", "original")
  @expanded @suite in ["full", "smoke"]
  @sync @expanded or System.get_env("SYNC") == "1"
  @insert_settings if(@sync, do: " SETTINGS async_insert=0", else: "")
  @schema [
    id: :uint64,
    user_id: :uint32,
    event_type: :string,
    timestamp: :datetime,
    value: :float64,
    count: :int64,
    metadata: :string
  ]
  @types [:u64, :u32, :string, :datetime, :f64, :i64, :string]
  @unix_types List.replace_at(@types, 3, :u32)
  @keys Keyword.keys(@schema)

  def start do
    {:ok, _} = Task.Supervisor.start_link(name: Compare.Workers)
    host = System.fetch_env!("CH_HOST")
    {:ok, ch} = Ch.start_link(hostname: host, port: 8123, database: "default", pool_size: 1)
    {:ok, na} = Natch.start_link(host: host, port: 9000, database: "default")
    pi = Pillar.Connection.new("http://#{host}:8123/default")
    IO.inspect(Ch.query!(ch, "SELECT version(), timezone(), getSetting('use_query_cache')").rows)

    if @sync do
      :ok = Natch.execute(na, "SET async_insert=0")

      {:ok, [%{async: 0}]} =
        Natch.select_rows(na, "SELECT toUInt8(getSetting('async_insert')) AS async")

      IO.puts("Sync inserts")
    end

    c = %{ch: ch, na: na, pi: pi}

    c =
      if @expanded do
        Map.merge(c, %{req: ExplorerClient.new(host), lf: LogflareWriter.start(host)})
      else
        c
      end

    :rand.seed(:exsss, {61, 37, 11})
    table = "ch_bench_" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
    IO.puts("scratch #{table}")
    sql = String.replace(Helpers.create_test_table(table), "IF NOT EXISTS ", "")
    Ch.query!(ch, sql)

    try do
      case System.argv() do
        ["select", n] -> selects(c, table, String.to_integer(n), false)
        ["maps", n] -> selects(c, table, String.to_integer(n), true)
        ["insert", n | clients] -> inserts(c, table, String.to_integer(n), clients)
      end
    after
      Ch.query!(ch, "DROP TABLE #{table} SYNC", [], @opts)
      IO.puts("dropped #{table}")
    end
  end

  # Fail inside the table owner's try/after so a worker failure still runs DROP.
  defp worker(fun) do
    Task.Supervisor.async_nolink(Compare.Workers, fun) |> Task.await(:infinity)
  end

  defp trials(n), do: if(@suite == "smoke", do: 1, else: n)
  defp rounds(n), do: if(n >= 1_000_000, do: 5, else: if(n >= 100_000, do: 9, else: 15))

  defp print(label, client, t, index) do
    IO.puts("sample,#{label},#{client},#{index},#{t}")
  end

  defp selects(c, table, n, maps) do
    worker(fn ->
      {columns, schema} = Helpers.generate_test_data_optimized(n)
      :ok = Natch.insert_cols(c.na, table, columns, schema)
    end)

    [[^n, filtered]] =
      Ch.query!(c.ch, "SELECT count(), countIf(user_id < 1000) FROM #{table}").rows

    IO.inspect({n, filtered}, label: "counts")

    cases = [
      {:grouped, "SELECT event_type, count(*) as cnt FROM #{table} GROUP BY event_type", 5, 31},
      {:filtered, "SELECT * FROM #{table} WHERE user_id < 1000", filtered, 15},
      {:all, "SELECT * FROM #{table}", n, rounds(n)}
    ]

    cases = if maps, do: [{:utc_maps, "SELECT * FROM #{table}", n, rounds(n)}], else: cases

    for {label, query, size, reps} <- cases do
      clients = read_clients(label, @expanded)

      for i <- 0..trials(reps) do
        order = Enum.shuffle(clients)

        checks =
          for client <- order do
            worker(fn ->
              {elapsed, data} = :timer.tc(fn -> read(c, client, query) end)
              ^size = count(data)
              print(label, client, elapsed, i)

              if i == 0 do
                if maps do
                  [%{"timestamp" => %DateTime{time_zone: "Etc/UTC"}} | _] = data
                end

                checksum(data, label)
              end
            end)
          end

        if i == 0 do
          IO.inspect(Enum.zip(order, checks), label: "checksums")
          [_] = Enum.uniq(checks)
        end
      end
    end
  end

  defp read_clients(:utc_maps, expanded) do
    [:ch_utc, :natch_utc, :pillar] ++ if(expanded, do: [:req_ch_utc], else: [])
  end

  defp read_clients(label, expanded) do
    base = [:ch, :natch_cols, :natch_rows, :pillar]
    unix = if label == :grouped, do: [], else: [:ch_unix, :ch_unix_maps]
    base ++ unix ++ if(expanded, do: [:req_ch, :ch_zstd], else: [])
  end

  defp count(%Explorer.DataFrame{} = df), do: Explorer.DataFrame.n_rows(df)
  defp count(rows) when is_list(rows), do: length(rows)

  defp count(cols) when is_map(cols) do
    [size] = cols |> Map.values() |> Enum.map(&length/1) |> Enum.uniq()
    size
  end

  defp read(c, :req_ch, sql), do: ExplorerClient.read(c.req, sql)
  defp read(c, :req_ch_utc, sql), do: ExplorerClient.rows(read(c, :req_ch, sql))

  defp read(c, :ch_zstd, sql) do
    result =
      Ch.query!(c.ch, sql, [],
        decode: false,
        timeout: 120_000,
        settings: [enable_http_compression: 1],
        headers: [{"accept-encoding", "zstd"}]
      )

    {"content-encoding", "zstd"} = List.keyfind(result.headers, "content-encoding", 0)
    data = result.data |> IO.iodata_to_binary() |> :zstd.decompress() |> IO.iodata_to_binary()
    [_names, _types | rows] = Ch.RowBinary.decode_names_and_types_and_rows(data)
    rows
  end

  defp read(c, :ch, sql), do: Ch.query!(c.ch, sql, [], @opts).rows
  defp read(c, :ch_unix, sql), do: Ch.query!(c.ch, sql, [], [types: @unix_types] ++ @opts).rows

  defp read(c, :ch_unix_maps, sql) do
    for [id, user, event, ts, val, cnt, meta] <- read(c, :ch_unix, sql) do
      %{
        id: id,
        user_id: user,
        event_type: event,
        timestamp: ts,
        value: val,
        count: cnt,
        metadata: meta
      }
    end
  end

  defp read(c, :ch_utc, sql) do
    types = List.replace_at(@types, 3, {:datetime, "UTC"})
    rows = Ch.query!(c.ch, sql, [], [types: types] ++ @opts).rows

    Enum.map(rows, fn [id, user, event, ts, val, cnt, meta] ->
      %{
        "id" => id,
        "user_id" => user,
        "event_type" => event,
        "timestamp" => ts,
        "value" => val,
        "count" => cnt,
        "metadata" => meta
      }
    end)
  end

  defp read(c, :natch_utc, sql) do
    Enum.map(read(c, :natch_rows, sql), fn row ->
      %{
        "id" => row.id,
        "user_id" => row.user_id,
        "event_type" => row.event_type,
        "timestamp" => DateTime.from_unix!(row.timestamp),
        "value" => row.value,
        "count" => row.count,
        "metadata" => row.metadata
      }
    end)
  end

  defp read(c, :natch_cols, sql), do: Natch.select_cols!(c.na, sql)
  defp read(c, :natch_rows, sql), do: Natch.select_rows!(c.na, sql)

  defp read(c, :pillar, sql) do
    {:ok, rows} = Pillar.select(c.pi, sql, %{}, Map.new(@opts))
    rows
  end

  defp checksum(%Explorer.DataFrame{} = df, label), do: checksum(ExplorerClient.rows(df), label)

  defp checksum(data, label) do
    keys = if label == :grouped, do: [:event_type, :cnt], else: @keys

    if is_map(data) do
      Enum.zip_reduce(Enum.map(keys, &Map.fetch!(data, &1)), 0, &sum_row/2)
    else
      strings = Enum.map(keys, &Atom.to_string/1)

      Enum.reduce(data, 0, fn
        row, acc when is_list(row) -> sum_row(row, acc)
        %{event_type: _} = row, acc -> sum_row(Enum.map(keys, &Map.fetch!(row, &1)), acc)
        row, acc -> sum_row(Enum.map(strings, &Map.fetch!(row, &1)), acc)
      end)
    end
  end

  defp sum_row([a, b, c, %NaiveDateTime{} = t, e, f, g], sum),
    do: sum_row([a, b, c, NaiveDateTime.diff(t, ~N[1970-01-01 00:00:00]), e, f, g], sum)

  defp sum_row([a, b, c, %DateTime{} = t, e, f, g], sum),
    do: sum_row([a, b, c, DateTime.to_unix(t), e, f, g], sum)

  defp sum_row(row, sum), do: sum + :erlang.phash2(row)

  defp inserts(c, table, n, names) do
    variants =
      if @expanded do
        [:ch_maps, :ch_next, :ch_zstd, :ch_next_zstd, :req_ch, :logflare, :natch_rows, :pillar]
      else
        [:ch, :ch_maps, :ch_unix, :natch_cols, :natch_unix, :natch_rows, :pillar]
      end

    clients = Enum.filter(variants, &(names == [] or to_string(&1) in names))
    true = clients != []

    for i <- 0..trials(rounds(n)), client <- Enum.shuffle(clients), reduce: nil do
      previous ->
        :erlang.garbage_collect(c.na)

        worker(fn ->
          input = prepare(n, client)

          if i == 0 and client in [:ch_next, :logflare] do
            expected = Ch.RowBinary.encode_rows(lists(input), @types) |> IO.iodata_to_binary()

            encoded =
              if client == :ch_next, do: ChNext.encode(input), else: LogflareWriter.encode(input)

            ^expected = IO.iodata_to_binary(encoded)

            if client == :ch_next do
              body = "INSERT INTO #{table}#{@insert_settings} FORMAT RowBinary\n" <> expected
              compressed = :zstd.compress(body)
              ^body = IO.iodata_to_binary(:zstd.decompress(compressed))
              IO.puts("bytes,#{n},#{byte_size(body)},#{IO.iodata_length(compressed)}")
            end
          end

          :erlang.garbage_collect()
          {elapsed, :ok} = :timer.tc(fn -> write(c, table, client, input) end)
          print("insert_#{n}", client, elapsed, i)
        end)

        sql =
          "SELECT count(), sum(cityHash64(id,user_id,event_type,timestamp,value,count,metadata)) FROM #{table}"

        [[^n, hash]] = Ch.query!(c.ch, sql, [], @opts).rows
        if i == 0, do: IO.puts("data,#{n},#{client},#{hash}")

        if previous && previous != hash,
          do: raise("Data mismatch for #{client}, #{hash} vs #{previous}")

        Ch.query!(c.ch, "TRUNCATE TABLE #{table} SYNC", [], @opts)
        hash
    end
  end

  defp prepare(n, :natch_unix), do: elem(Helpers.generate_test_data_optimized(n), 0)

  defp prepare(n, :ch_unix) do
    cols = prepare(n, :natch_unix)
    Enum.zip_with(Enum.map(@keys, &Map.fetch!(cols, &1)), &Function.identity/1)
  end

  defp prepare(n, :natch_cols) do
    cols = prepare(n, :natch_unix)
    %{cols | timestamp: Enum.map(cols.timestamp, &DateTime.from_unix!/1)}
  end

  defp prepare(n, :ch), do: lists(Helpers.generate_test_data_rows(n))
  defp prepare(n, _), do: Helpers.generate_test_data_rows(n)

  defp lists(rows) do
    Enum.map(rows, fn r ->
      [r.id, r.user_id, r.event_type, r.timestamp, r.value, r.count, r.metadata]
    end)
  end

  defp write(c, table, :req_ch, rows), do: ExplorerClient.write(c.req, table, rows)
  defp write(c, table, :logflare, rows), do: LogflareWriter.write(c.lf, table, rows)

  defp write(c, table, client, rows) when client in [:ch_next, :ch_zstd, :ch_next_zstd] do
    data =
      if client == :ch_zstd,
        do: Ch.RowBinary.encode_rows(lists(rows), @types),
        else: ChNext.encode(rows)

    body = ["INSERT INTO #{table}#{@insert_settings} FORMAT RowBinary\n", data]

    if client == :ch_next do
      Ch.query!(c.ch, body, [], @opts)
    else
      payload = :zstd.compress(body)

      Ch.query!(c.ch, payload, [],
        command: :insert,
        headers: [{"content-encoding", "zstd"}],
        timeout: 120_000
      )
    end

    :ok
  end

  defp write(c, table, :ch_maps, rows), do: write(c, table, :ch, lists(rows))

  defp write(c, table, client, rows) when client in [:ch, :ch_unix] do
    types = if client == :ch, do: @types, else: @unix_types

    Ch.query!(
      c.ch,
      "INSERT INTO #{table}#{@insert_settings} FORMAT RowBinary",
      rows,
      [types: types] ++ @opts
    )

    :ok
  end

  defp write(c, table, :natch_rows, rows), do: Natch.insert_rows!(c.na, table, rows, @schema)

  defp write(c, table, client, cols) when client in [:natch_cols, :natch_unix],
    do: Natch.insert_cols!(c.na, table, cols, @schema)

  defp write(c, table, :pillar, rows) do
    {:ok, _} = Pillar.insert_to_table(c.pi, table <> @insert_settings, rows, Map.new(@opts))
    :ok
  end
end

Compare.start()
