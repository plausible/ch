defmodule Ch.HTTP.DecompressionTest do
  use ExUnit.Case, async: true

  alias Ch.HTTP.Decompression

  test "gzip accepts one byte at a time and validates the trailer" do
    data = :zlib.gzip("one row")
    assert_stream("gzip", data, "one row")

    z = Decompression.open("gzip")

    try do
      Decompression.feed(z, binary_part(data, 0, byte_size(data) - 1))
      assert catch_error(Decompression.finish(z)) == :data_error
    after
      Decompression.close(z)
    end
  end

  if Code.ensure_loaded?(:zstd) do
    test "Zstd accepts one byte at a time and drains unconsumed input" do
      data = :zstd.compress("one row") |> IO.iodata_to_binary()
      assert_stream("zstd", data, "one row")
      rows = String.duplicate("abc", 200_000)
      z = Decompression.open("zstd")

      try do
        output = Decompression.feed(z, IO.iodata_to_binary(:zstd.compress(rows)))
        assert output <> Decompression.finish(z) == rows
      after
        Decompression.close(z)
      end
    end
  end

  defp assert_stream(encoding, data, expected) do
    z = Decompression.open(encoding)

    try do
      chunks = for <<byte <- data>>, do: Decompression.feed(z, <<byte>>)
      assert IO.iodata_to_binary(chunks) == expected
      assert Decompression.finish(z) == ""
    after
      Decompression.close(z)
    end
  end
end
