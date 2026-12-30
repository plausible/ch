# Run from bench/clients after setup.sh and logs/setup.sh.
Code.require_file("probes/pageviews.exs")
Code.require_file("probes/zstd/insert.exs")
Code.require_file("logs/load.exs")
Code.require_file("logs/rows.exs")

Code.require_file("range.exs", __DIR__)
RangeProbe.compile_variants()
source = File.read!(Path.join(__DIR__, "checked.exs"))
[{CheckedBlocks, _}] = Code.compile_string(source)

[{ShiftBlocks, _}] =
  source
  |> String.replace("defmodule CheckedBlocks", "defmodule ShiftBlocks")
  |> String.replace("alias Ch.RowBinary, as: RB", "alias WithShifts, as: RB")
  |> String.replace("u >= 0 and u <= 0xFFFFFFFFFFFFFFFF", ":erlang.bsr(u, 64) == 0")
  |> String.replace("u >= 0 and u <= 0xFFFFFFFF", ":erlang.bsr(u, 32) == 0")
  |> Code.compile_string()

defmodule DispatchProbe do
  alias Ch.RowBinary, as: RB
  alias Logflare.Bench.ClickHousePipelineData, as: Data
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.{Ingester, QueryTemplates}
  @opts [command: :insert, timeout: :infinity]

  # Change only short strings in a temporary copy of the encoder, leaving Ch loaded.
  defp compile_sized do
    src = File.read!("../../lib/ch/row_binary.ex")
    anchor = "  def encode(type, str) when type in [:string, :binary] do"
    [head, tail] = String.split(src, anchor)

    clause = """
      def encode(t,s) when t in [:string,:binary] and is_binary(s) and byte_size(s)<64,
        do: <<byte_size(s),s::binary-size(byte_size(s))>>
    """

    [{ShortSized, _}] =
      Code.compile_string(
        String.replace(head, "defmodule Ch.RowBinary do", "defmodule ShortSized do") <>
          clause <> anchor <> tail
      )
  end

  defp encode(:stock, rows, types), do: IO.iodata_to_binary(WithRanges._encode_rows(rows, types))
  defp encode(:shift, rows, types), do: IO.iodata_to_binary(WithShifts._encode_rows(rows, types))
  defp encode(:packed_shift, rows, types), do: ShiftBlocks.encode(rows, types, :packed)
  defp encode(:sized, rows, types), do: IO.iodata_to_binary(ShortSized._encode_rows(rows, types))
  defp encode(mode, rows, types), do: CheckedBlocks.encode(rows, types, mode)

  defp check do
    strings =
      [nil, "", "🍋", ["a", ["b"] | "c"]] ++
        Enum.map([62, 63, 64, 127, 128, 16383, 16384], &:binary.copy("x", &1))

    maps =
      for size <- [0, 1, 32, 33, 127, 128] do
        Map.new(1..size//1, fn i ->
          {Integer.to_string(i), Enum.at(strings, rem(i, length(strings)))}
        end)
      end

    types = [
      :string,
      :binary,
      :u64,
      :u32,
      {:map, :string, :string},
      {:array, :u16},
      {:nullable, :string}
    ]

    rows =
      for s <- strings,
          m <- maps ++ [nil, [{"a", "b"}], %{["k"] => [1 | "v"]}],
          u <- [0, nil, 0xFFFFFFFF] do
        [s, s, if(u == 0, do: 0xFFFFFFFFFFFFFFFF, else: u), u, m, [0, 65535], s]
      end

    expected = IO.iodata_to_binary(RB.encode_rows(rows, types))

    for mode <- [:stock, :shift, :sized, :packed, :packed_shift, :maps] do
      ^expected = encode(mode, rows, RB.encoding_types(types))

      for {type, n} <- [u32: -1, u64: -1, u32: 0x100000000, u64: 0x10000000000000000] do
        try do
          encode(mode, [[n]], [type])
          raise "accepted invalid integer"
        rescue
          ArgumentError -> :ok
        end
      end
    end

    IO.puts("checked,#{length(rows)},#{byte_size(expected)}")
  end

  defp data(:pages, n, table) do
    ddl =
      "CREATE TABLE #{table} (#{Pageviews.ddl()}) ENGINE=MergeTree ORDER BY (site_id,ts,user_id)"

    {ddl, "", Pageviews.types(), Pageviews.input(:ch, n),
     [:stock, :shift, :sized, :packed, :packed_shift]}
  end

  # Multiply by odd constants modulo 2^64 so user and session IDs span the word.
  defp data(:wide_ids, n, table) do
    {ddl, cols, types, pages, _} = data(:pages, n, table)

    rows =
      for [site, name, host, path, user, session | tail] <- pages do
        [
          site,
          name,
          host,
          path,
          rem(user * 0x9E3779B97F4A7C15, 0x10000000000000000),
          rem(session * 0xD1342543DE82EF95, 0x10000000000000000) | tail
        ]
      end

    {ddl, cols, types, rows, [:stock, :shift, :packed, :packed_shift]}
  end

  defp data(:logs, n, table) do
    ddl = QueryTemplates.create_logs_table_statement(table, engine: "MergeTree", ttl_days: nil)
    cols = Enum.join(Ingester.columns_for_type(:log), ",")
    {compiled, id} = Data.compiled(:log)

    logs =
      for e <- Data.batch(:log, n, :realistic),
          do: e |> LogRows.mapped(compiled, id) |> LogRows.project()

    {String.replace(ddl, "IF NOT EXISTS ", ""), " (#{cols})", LogRows.types(), logs,
     [:stock, :shift, :sized, :packed, :packed_shift, :maps]}
  end

  defp write(pool, sql, rows, types, mode, codec) do
    blocks = ZstdBody.blocks(rows, &encode(mode, &1, types), {:bytes, 128 * 1024})
    opts = if codec == :plain, do: @opts, else: [headers: [{"content-encoding", "zstd"}]] ++ @opts

    Ch.run(
      pool,
      fn conn ->
        send_body = &Enum.into(&1, Ch.stream(conn, [], [], opts))

        case codec do
          :plain -> send_body.(Stream.concat([sql], blocks))
          :zstd -> ZstdBody.stream(sql, blocks, 1, send_body)
        end
      end,
      timeout: :infinity
    )
  end

  defp run(pool, shape, n, rounds) do
    table = "ch_dispatch_" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
    {ddl, columns, declared, rows, modes} = data(shape, n, table)
    types = RB.encoding_types(declared)

    sql =
      "INSERT INTO #{table}#{columns} SETTINGS async_insert=0, low_cardinality_allow_in_native_format=0 FORMAT RowBinary\n"

    for chunk <- Enum.chunk_every(rows, 1024) do
      expected = IO.iodata_to_binary(RB.encode_rows(chunk, declared))
      for mode <- modes, do: ^expected = encode(mode, chunk, types)
    end

    Ch.query!(pool, ddl)
    IO.puts("scratch,#{shape},#{table}")

    try do
      check = fn ->
        [[^n, hash]] = Ch.query!(pool, "SELECT count(),sum(cityHash64(*)) FROM #{table}").rows
        Ch.query!(pool, "TRUNCATE TABLE #{table} SYNC")
        hash
      end

      %Ch.Result{num_rows: ^n} = write(pool, sql, rows, types, :stock, :plain)
      expected = check.()
      IO.puts("reference,#{shape},#{n},#{expected}")
      cases = for mode <- modes, codec <- [:plain, :zstd], do: {mode, codec}

      for round <- 0..rounds, {mode, codec} <- Enum.shuffle(cases) do
        :erlang.garbage_collect()

        {us, %Ch.Result{num_rows: ^n}} =
          :timer.tc(fn -> write(pool, sql, rows, types, mode, codec) end)

        ^expected = check.()
        IO.puts("sample,#{shape},#{codec},#{round},#{mode},#{us}")
      end
    after
      Ch.query!(pool, "DROP TABLE #{table} SYNC")
      IO.puts("dropped,#{shape},#{table}")
    end
  end

  def main(args) do
    compile_sized()
    check()
    seed = System.get_env("CH_SEED", "97") |> String.to_integer()
    :rand.seed(:exsss, {22, 45, seed})
    IO.puts("seed,#{seed}")
    {:ok, pool} = Ch.start_link(hostname: System.fetch_env!("CH_HOST"), port: 8123, pool_size: 1)
    [[version, "UTC"]] = Ch.query!(pool, "SELECT version(),timezone()").rows
    IO.puts("runtime,#{version},#{System.version()},#{System.otp_release()}")

    cases =
      case args do
        ["smoke"] -> [{:pages, 2123, 1}, {:wide_ids, 2123, 1}, {:logs, 115, 1}]
        ["full"] -> [{:pages, 150_000, 11}, {:wide_ids, 150_000, 11}, {:logs, 10_000, 11}]
      end

    for {shape, n, rounds} <- cases do
      Task.async(fn -> run(pool, shape, n, rounds) end) |> Task.await(:infinity)
    end
  end
end

DispatchProbe.main(System.argv())
