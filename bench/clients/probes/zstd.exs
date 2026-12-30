Code.require_file("pageviews.exs", __DIR__)
Code.require_file("zstd/insert.exs", __DIR__)

defmodule ZstdInsert do
  @opts [command: :insert, timeout: :infinity]
  @zstd [headers: [{"content-encoding", "zstd"}]] ++ @opts
  @types Pageviews.types()

  def main([link, encoder, n, trials | modes]) do
    rows = String.to_integer(n)
    runs = String.to_integer(trials)
    true = rows > 0 and runs > 0 and modes != [] and encoder in ["ch", "packed"]
    host = System.fetch_env!("CH_HOST")
    admin = connect(host, 8123)

    writer =
      case System.get_env("CH_PROXY_PORT") do
        nil -> admin
        p -> connect("127.0.0.1", String.to_integer(p))
      end

    table = "ch_zbench_" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
    sql = "INSERT INTO #{table} SETTINGS async_insert=0 FORMAT RowBinary\n"

    create =
      "CREATE TABLE #{table} (#{Pageviews.ddl()}) ENGINE=MergeTree ORDER BY (site_id, ts, user_id)"

    Ch.query!(admin, create)
    IO.puts(:stderr, "scratch #{table}")

    try do
      reference =
        Task.async(fn ->
          data = Pageviews.input(:ch, rows)
          body = IO.iodata_to_binary([sql, Ch.RowBinary.encode_rows(data, @types)])
          ^rows = Ch.query!(admin, body, [], @opts).num_rows
          {rows2, digest} = check(admin, table)
          ^rows = rows2
          {body, digest}
        end)
        |> Task.await(:infinity)

      {body, digest} = reference

      for mode <- modes do
        Ch.query!(admin, "TRUNCATE TABLE #{table} SYNC")
        spec = parse(mode)
        # Check bytes once in a separate process. No forced GC between timed requests.
        size =
          Task.async(fn ->
            data = Pageviews.input(:ch, rows)
            packed = emit(spec, encoder, sql, data, &Enum.to_list/1) |> IO.iodata_to_binary()

            ^body =
              if elem(spec, 0) == "plain",
                do: packed,
                else: IO.iodata_to_binary(:zstd.decompress(packed))

            byte_size(packed)
          end)
          |> Task.await(:infinity)

        samples =
          Task.async(fn ->
            data = Pageviews.input(:ch, rows)

            Ch.run(
              writer,
              fn conn ->
                [[1]] = Ch.query!(conn, "SELECT 1").rows

                for i <- 0..runs do
                  {us, %Ch.Result{num_rows: ^rows}} =
                    :timer.tc(fn ->
                      emit(spec, encoder, sql, data, fn chunks ->
                        opts = if elem(spec, 0) == "plain", do: @opts, else: @zstd

                        if elem(spec, 1) == 0 do
                          Ch.query!(conn, chunks, [], opts)
                        else
                          Enum.into(chunks, Ch.stream(conn, [], [], opts))
                        end
                      end)
                    end)

                  {i, us}
                end
              end,
              timeout: :infinity
            )
          end)
          |> Task.await(:infinity)

        copies = runs + 1
        expected = {copies * rows, rem(copies * digest, 18_446_744_073_709_551_616)}
        ^expected = check(admin, table)
        IO.puts(:stderr, "verified #{mode} #{inspect(expected)}")

        for {i, us} <- samples do
          IO.puts(Enum.join([link, encoder, n, mode, i, byte_size(body), size, us], ","))
        end
      end
    after
      Ch.query!(admin, "DROP TABLE #{table} SYNC")
      IO.puts(:stderr, "dropped #{table}")
    end
  end

  defp connect(host, port) do
    {:ok, pool} = Ch.start_link(hostname: host, port: port, database: "default", pool_size: 1)
    pool
  end

  defp check(conn, table) do
    [[n, digest]] = Ch.query!(conn, "SELECT count(), sum(cityHash64(*)) FROM #{table}").rows
    {n, digest}
  end

  defp parse(mode) do
    case String.split(mode, ":") do
      ["plain"] ->
        {"plain", 0, 0}

      ["plain", n] ->
        {"plain", String.to_integer(n), 0}

      [kind, level] when kind in ["batch", "row"] ->
        {kind, 0, String.to_integer(level)}

      [kind, n, level] when kind in ["stream", "frames"] ->
        {kind, String.to_integer(n), String.to_integer(level)}
    end
  end

  defp encode("ch", rows), do: Ch.RowBinary.encode_rows(rows, @types)
  defp encode("packed", rows), do: Pageviews.pack(rows)

  defp emit({"plain", 0, _}, enc, sql, rows, send_body), do: send_body.([sql, encode(enc, rows)])

  defp emit({"batch", 0, level}, enc, sql, rows, send_body) do
    send_body.(:zstd.compress([sql, encode(enc, rows)], %{compressionLevel: level}))
  end

  defp emit({"plain", n, _}, enc, sql, rows, send_body) do
    send_body.(Stream.concat([sql], blocks(rows, n, enc)))
  end

  defp emit({"stream", n, level}, enc, sql, rows, send_body) do
    ZstdBody.stream(sql, blocks(rows, n, enc), level, send_body)
  end

  defp emit({kind, n, level}, enc, sql, rows, send_body) do
    {:ok, ctx} = :zstd.context(:compress, %{compressionLevel: level})

    try do
      case kind do
        "row" ->
          # A separate frame per row with a reused context and only one HTTP write.
          frames = Enum.map(rows, fn row -> :zstd.compress(encode(enc, [row]), ctx) end)
          send_body.([:zstd.compress(sql, ctx), frames])

        "frames" ->
          parts = Stream.concat([sql], blocks(rows, n, enc))
          send_body.(Stream.map(parts, &:zstd.compress(&1, ctx)))
      end
    after
      :zstd.close(ctx)
    end
  end

  defp blocks(rows, 1, enc), do: Stream.map(rows, fn row -> encode(enc, [row]) end)

  defp blocks(rows, n, enc) when n > 1 do
    Stream.unfold(rows, fn
      [] ->
        nil

      rest ->
        {chunk, tail} = Enum.split(rest, n)
        {encode(enc, chunk), tail}
    end)
  end
end

ZstdInsert.main(System.argv())
