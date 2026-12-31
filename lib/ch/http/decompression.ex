defmodule Ch.HTTP.Decompression do
  @moduledoc false

  def open("gzip") do
    z = :zlib.open()
    :ok = :zlib.inflateInit(z, 31, :reset)
    {:gzip, z}
  end

  if Code.ensure_loaded?(:zstd) do
    def open("zstd") do
      {:ok, ctx} = :zstd.context(:decompress)
      {:zstd, ctx}
    end
  else
    def open("zstd"), do: raise(ArgumentError, "Zstd decoding requires OTP 28 or later")
  end

  def open(other), do: raise(ArgumentError, "unsupported content encoding: #{inspect(other)}")

  def feed({:gzip, z}, chunk), do: IO.iodata_to_binary(:zlib.inflate(z, chunk))

  if Code.ensure_loaded?(:zstd) do
    def feed({:zstd, ctx}, chunk), do: IO.iodata_to_binary(inflate(ctx, chunk))

    defp inflate(ctx, chunk) do
      case :zstd.stream(ctx, chunk) do
        {:continue, output} -> output
        {:continue, rest, output} -> [output, inflate(ctx, rest)]
      end
    end
  end

  def finish({:gzip, z}) do
    :ok = :zlib.inflateEnd(z)
    ""
  end

  if Code.ensure_loaded?(:zstd) do
    # OTP may accept a truncated frame. The row decoder must still check for incomplete rows.
    def finish({:zstd, ctx}) do
      {:done, output} = :zstd.finish(ctx, "")
      IO.iodata_to_binary(output)
    end
  end

  def close({:gzip, z}), do: :zlib.close(z)

  if Code.ensure_loaded?(:zstd) do
    def close({:zstd, ctx}), do: :zstd.close(ctx)
  end
end
