Code.require_file("natch/bench/helpers.ex")
Code.require_file("extra.exs")

defmodule InsertProbe do
  alias Ch.RowBinary, as: RB
  @types [:u64, :u32, :string, :datetime, :f64, :i64, :string]
  defp lists(rows),
    do:
      Enum.map(rows, fn r ->
        [r.id, r.user_id, r.event_type, r.timestamp, r.value, r.count, r.metadata]
      end)

  defp encode(:current, rows), do: RB.encode_rows(lists(rows), @types)

  defp encode(:chunks, rows) do
    rows
    |> Enum.chunk_every(4096)
    |> Enum.map(fn chunk -> IO.iodata_to_binary(encode(:current, chunk)) end)
  end

  defp encode(:direct, rows) do
    Enum.map(rows, fn r ->
      [
        RB.encode(:u64, r.id),
        RB.encode(:u32, r.user_id),
        RB.encode(:string, r.event_type),
        RB.encode(:datetime, r.timestamp),
        RB.encode(:f64, r.value),
        RB.encode(:i64, r.count),
        RB.encode(:string, r.metadata)
      ]
    end)
  end

  defp encode(:months, rows), do: ChNext.encode(rows)

  # Only valid for these generated rows. Numeric ranges and short string lengths are known.
  defp encode(:packed, rows) do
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
      seconds = DateTime.to_unix(t)

      <<acc::binary, id::64-little, uid::32-little, byte_size(ev), ev::binary, seconds::32-little,
        v::float-little-64, c::signed-little-64, byte_size(meta), meta::binary>>
    end)
  end

  def run(n, reps) do
    variants = [:current, :chunks, :direct, :packed, :months]
    :rand.seed(:exsss, {6, 7, 8})
    {:ok, conn} = Ch.start_link(hostname: System.fetch_env!("CH_HOST"), database: "default")
    table = "ch_probe_" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
    sql = "INSERT INTO #{table} SETTINGS async_insert=0 FORMAT RowBinary"
    Ch.query!(conn, String.replace(Bench.Helpers.create_test_table(table), "IF NOT EXISTS ", ""))
    IO.puts("scratch #{table}")

    try do
      {:ok, sup} = Task.Supervisor.start_link()

      for i <- 0..reps, v <- Enum.shuffle(variants), reduce: nil do
        prev ->
          Task.Supervisor.async_nolink(sup, fn ->
            rows = Bench.Helpers.generate_test_data_rows(n)

            if i == 0 do
              bytes = IO.iodata_to_binary(encode(:current, rows))
              ^bytes = IO.iodata_to_binary(encode(v, rows))
            end

            :erlang.garbage_collect()

            {us, result} =
              :timer.tc(fn ->
                if v == :current do
                  Ch.query!(conn, sql, lists(rows), types: @types, timeout: 120_000)
                else
                  Ch.query!(conn, [sql, "\n", encode(v, rows)], [], timeout: 120_000)
                end
              end)

            ^n = result.num_rows
            IO.puts("sample,#{n},#{v},#{i},#{us}")
          end)
          |> Task.await(:infinity)

          [[^n, hash]] =
            Ch.query!(
              conn,
              "SELECT count(), sum(cityHash64(id,user_id,event_type,timestamp,value,count,metadata)) FROM #{table}"
            ).rows

          if i == 0, do: IO.puts("checksum #{hash}")
          if prev, do: ^prev = hash
          Ch.query!(conn, "TRUNCATE TABLE #{table} SYNC")
          hash
      end
    after
      Ch.query!(conn, "DROP TABLE #{table} SYNC")
      IO.puts("dropped #{table}")
    end
  end
end

[n, reps] = System.argv() |> Enum.map(&String.to_integer/1)
InsertProbe.run(n, reps)
