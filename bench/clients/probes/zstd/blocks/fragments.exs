# Hold the content and 256 KiB block boundaries fixed. Vary only fragmentation.
Code.require_file("../../pageviews.exs", __DIR__)
Code.require_file("../insert.exs", __DIR__)

defmodule FragmentProbe do
  @block 256 * 1024
  @bytes 8 * 1024 * 1024

  defp split(bin, n) do
    chunks = for <<chunk::binary-size(n) <- bin>>, do: chunk
    tail = rem(byte_size(bin), n)
    if tail == 0, do: chunks, else: [chunks, binary_part(bin, byte_size(bin) - tail, tail)]
  end

  defp stream(inputs) do
    ZstdBody.stream(<<>>, inputs, 1, &Enum.to_list/1)
  end

  def main do
    :rand.seed(:exsss, {33, 16, 27})
    bytes = Pageviews.input(:ch, 110_000) |> Pageviews.pack() |> binary_part(0, @bytes)
    blocks = for <<block::binary-size(@block) <- bytes>>, do: block

    for size <- [512, 513, 1024, 4096, 65536, @block] do
      inputs = Enum.map(blocks, &split(&1, size))
      count = length(:erlang.iolist_to_iovec(hd(inputs)))

      cases = [
        list: fn -> stream(inputs) end,
        vec: fn -> stream(Stream.flat_map(inputs, &:erlang.iolist_to_iovec/1)) end,
        compact: fn -> stream(Stream.map(inputs, &IO.iodata_to_binary/1)) end,
        ready: fn -> stream(blocks) end,
        batch: fn -> :zstd.compress(inputs, %{compressionLevel: 1}) end
      ]

      for i <- 0..9, {name, fun} <- Enum.shuffle(cases) do
        :erlang.garbage_collect()
        {us, out} = :timer.tc(fun)

        if i == 0 do
          ^bytes = IO.iodata_to_binary(:zstd.decompress(IO.iodata_to_binary(out)))
        end

        IO.puts(Enum.join([size, count, name, i, IO.iodata_length(out), us], ","))
      end
    end
  end
end

FragmentProbe.main()
