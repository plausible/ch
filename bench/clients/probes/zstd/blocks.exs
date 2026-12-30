Code.require_file("../pageviews.exs", __DIR__)
Code.require_file("insert.exs", __DIR__)
Code.require_file("../../logs/load.exs", __DIR__)
Code.require_file("../../logs/rows.exs", __DIR__)

defmodule BlockBench do
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.{Ingester, QueryTemplates}
  alias Logflare.Bench.ClickHousePipelineData, as: Data

  @opts [command: :insert, timeout: :infinity, headers: [{"content-encoding", "zstd"}]]
  @level 1
  @suffix " SETTINGS async_insert=0 FORMAT RowBinary"

  defp fixture(name, n, table) when name in ["pages", "packed"] do
    ddl =
      "CREATE TABLE #{table} (#{Pageviews.ddl()}) ENGINE=MergeTree ORDER BY (site_id, ts, user_id)"

    {"INSERT INTO #{table}" <> @suffix, ddl, Pageviews.input(:ch, n), Pageviews.types()}
  end

  defp fixture(name, n, table) do
    {compiled, id} = Data.compiled(:log)
    shape = if name == "large", do: :large, else: :realistic

    rows =
      for e <- Data.batch(:log, n, shape), do: LogRows.project(LogRows.mapped(e, compiled, id))

    columns = Enum.join(Ingester.columns_for_type(:log), ", ")
    ddl = QueryTemplates.create_logs_table_statement(table, engine: "MergeTree", ttl_days: nil)

    {"INSERT INTO #{table} (#{columns})" <> @suffix, String.replace(ddl, "IF NOT EXISTS ", ""),
     rows, LogRows.types()}
  end

  defp inputs(rows, encode, "auto" <> kib) do
    ZstdBody.blocks(rows, encode, {:bytes, String.to_integer(kib) * 1024})
  end

  defp inputs(rows, encode, mode) do
    [kind, count] = String.split(mode, "-")
    blocks = ZstdBody.blocks(rows, encode, String.to_integer(count))

    case kind do
      "list" -> blocks
      "vec" -> Stream.flat_map(blocks, &:erlang.iolist_to_iovec/1)
      "bin" -> Stream.map(blocks, &IO.iodata_to_binary/1)
    end
  end

  defp run(c, mode, consume) do
    ZstdBody.stream(c.sql <> "\n", inputs(c.rows, c.encode, mode), @level, consume)
  end

  defp verify_bytes(c, mode, ref) do
    sizes =
      Enum.map(inputs(c.rows, c.encode, mode), fn input ->
        {IO.iodata_length(input), length(:erlang.iolist_to_iovec(input))}
      end)

    {input, entries} = Enum.unzip(sizes)
    bytes = run(c, mode, &Enum.to_list/1) |> IO.iodata_to_binary()
    ^ref = :zstd.decompress(bytes) |> IO.iodata_to_binary()

    IO.puts(
      Enum.join(
        [
          "shape",
          mode,
          byte_size(ref),
          byte_size(bytes),
          length(input),
          Enum.max(input),
          Enum.sum(entries),
          Enum.max(entries)
        ],
        ","
      )
    )
  end

  defp send_stream(c, mode) do
    Ch.run(
      c.writer,
      fn conn ->
        run(c, mode, &Enum.into(&1, Ch.stream(conn, [], [], @opts)))
      end,
      timeout: :infinity
    )
  end

  defp check(c, copies) do
    [[n, digest]] =
      Ch.query!(c.admin, "SELECT count(), sum(cityHash64(*)) FROM #{c.table}", [],
        timeout: :infinity
      ).rows

    true = n == copies * c.count
    digest
  end

  defp time(c, mode) do
    if c.writer do
      {us, %Ch.Result{num_rows: n}} = :timer.tc(fn -> send_stream(c, mode) end)
      true = n == c.count
      us
    else
      {us, bytes} = :timer.tc(fn -> run(c, mode, &Enum.to_list/1) end)
      true = IO.iodata_length(bytes) > 0
      us
    end
  end

  defp bench(c, modes, trials) do
    # One independent materialized Ch encoding is the reference for every mode.
    digest =
      Task.Supervisor.async_nolink(BlockBench.Workers, fn ->
        ref = IO.iodata_to_binary([c.sql, ?\n, Ch.RowBinary.encode_rows(c.rows, c.types)])
        for mode <- modes, do: verify_bytes(c, mode, ref)

        if c.admin do
          Ch.query!(c.admin, ref, [], command: :insert, timeout: :infinity)
          check(c, 1)
        end
      end)
      |> Task.await(:infinity)

    :rand.seed(:exsss, {31, 17, 9})

    for round <- 0..trials, mode <- Enum.shuffle(modes) do
      :erlang.garbage_collect()
      us = time(c, mode)
      IO.puts("time,#{mode},#{round},#{us}")
    end

    if c.admin do
      copies = 1 + (trials + 1) * length(modes)
      expected = rem(digest * copies, 18_446_744_073_709_551_616)
      ^expected = check(c, copies)
      IO.puts("verified,#{copies},#{c.count * copies},#{expected}")
    end
  end

  defp connect(host, port) do
    {:ok, pool} = Ch.start_link(hostname: host, port: port, database: "default", pool_size: 1)
    pool
  end

  def main([link, name, count, trials | modes]) do
    true = name in ["logs", "large", "pages", "packed"] and modes != []
    n = String.to_integer(count)
    {:ok, _} = Task.Supervisor.start_link(name: BlockBench.Workers)
    table = "ch_blocks_" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
    {sql, ddl, rows, types} = fixture(name, n, table)

    encode =
      if name == "packed", do: &Pageviews.pack/1, else: &Ch.RowBinary.encode_rows(&1, types)

    admin = if link != "cpu", do: connect(System.fetch_env!("CH_HOST"), 8123)

    writer =
      case link do
        "cpu" -> nil
        "direct" -> admin
        _ -> connect("127.0.0.1", System.fetch_env!("CH_PROXY_PORT") |> String.to_integer())
      end

    c = %{
      admin: admin,
      writer: writer,
      sql: sql,
      table: table,
      rows: rows,
      types: types,
      count: n,
      encode: encode
    }

    IO.puts("run,#{link},#{name},#{count},#{trials},#{@level}")

    if admin do
      IO.puts("scratch,#{table}")
      Ch.query!(admin, ddl)
    end

    try do
      bench(c, modes, String.to_integer(trials))
    after
      if admin do
        Ch.query!(admin, "DROP TABLE #{table} SYNC", [], timeout: :infinity)
        IO.puts("dropped,#{table}")
      end
    end
  end
end

BlockBench.main(System.argv())
