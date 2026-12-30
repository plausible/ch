# Example for Ch b252bbc and OTP 28+. One connection, one HTTP request, one Zstd frame.
defmodule ZstdBody do
  def insert!(pool, sql, rows, types, level \\ 1, block_rows \\ 2048)
      when is_binary(sql) and is_list(rows) and is_integer(block_rows) and block_rows > 0 do
    blocks =
      Stream.unfold(rows, fn
        [] ->
          nil

        rest ->
          {chunk, tail} = Enum.split(rest, block_rows)
          {Ch.RowBinary.encode_rows(chunk, types), tail}
      end)

    Ch.run(
      pool,
      fn conn ->
        opts = [command: :insert, headers: [{"content-encoding", "zstd"}], timeout: :infinity]

        stream(sql <> "\n", blocks, level, fn chunks ->
          Enum.into(chunks, Ch.stream(conn, [], [], opts))
        end)
      end,
      timeout: :infinity
    )
  end

  # The consumer must drain the chunks here, in the process that owns ctx.
  def stream(sql, blocks, level, consume) do
    {:ok, ctx} = :zstd.context(:compress, %{compressionLevel: level})

    try do
      parts = Stream.concat([[sql], blocks, [:finish]])

      chunks =
        Stream.map(parts, fn
          :finish ->
            {:done, bytes} = :zstd.finish(ctx, <<>>)
            bytes

          block ->
            feed(ctx, block)
        end)

      consume.(Stream.reject(chunks, &(&1 == <<>>)))
    after
      :zstd.close(ctx)
    end
  end

  # OTP can return unconsumed input along with the compressed output.
  defp feed(ctx, data) do
    case :zstd.stream(ctx, data) do
      {:continue, out} -> out
      {:continue, rest, out} -> [out | feed(ctx, rest)]
    end
  end
end
