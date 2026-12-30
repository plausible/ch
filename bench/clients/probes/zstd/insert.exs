# Example for Ch b252bbc and OTP 28+. One connection, one HTTP request, one Zstd frame.
defmodule ZstdBody do
  def insert!(pool, sql, rows, types, level \\ 1, block_size \\ {:bytes, 128 * 1024})
      when is_binary(sql) and is_list(rows) do
    blocks = blocks(rows, &Ch.RowBinary.encode_rows(&1, types), block_size)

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

  # The byte target is soft. One unusually wide row or a sudden change in
  # distribution can exceed it. Only the previous block determines the next.
  def blocks(rows, encode, {:bytes, target}) when is_integer(target) and target > 0 do
    Stream.unfold({rows, 64}, fn
      {[], _} ->
        nil

      {rest, n} ->
        {chunk, tail} = Enum.split(rest, n)
        body = IO.iodata_to_binary(encode.(chunk))
        next = div(target * n, max(1, byte_size(body))) |> max(1) |> min(2048)
        {body, {tail, next}}
    end)
  end

  def blocks(rows, encode, n) when is_integer(n) and n > 0 do
    Stream.unfold(rows, fn
      [] ->
        nil

      rest ->
        {chunk, tail} = Enum.split(rest, n)
        {encode.(chunk), tail}
    end)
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
