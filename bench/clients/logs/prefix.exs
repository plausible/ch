# Standalone, offline test. Alter short length prefixes only in this VM, never on disk.

defmodule PrefixProbe do
  alias Logflare.Backends.Adaptor.ClickHouseAdaptor.Ingester

  def run(logs) do
    # Match the original code, including longer lengths. Short prefixes may be bare
    # byte integers in Erlang iodata instead of separate one-byte binaries.
    encoder = File.read!("logflare/row_binary_encoder.ex")
    [head, calls] = String.split(encoder, "varint(n >>> 7)::binary>>")

    prefix = """
    defp prefix(n) when n >= 0 and n < 128, do: n
    defp prefix(n), do: varint(n)
    """

    [head, "varint(n >>> 7)::binary>>\n", prefix, String.replace(calls, "varint(", "prefix(")]
    |> IO.iodata_to_binary()
    |> String.replace("ClickHouseAdaptor.RowBinaryEncoder", "ClickHouseAdaptor.ShortEncoder")
    |> Code.compile_string()

    File.read!("logflare/ingester.ex")
    |> String.replace("ClickHouseAdaptor.Ingester", "ClickHouseAdaptor.ShortIngester")
    |> String.replace(
      "ClickHouseAdaptor.RowBinaryEncoder",
      "ClickHouseAdaptor.ShortEncoder, as: RowBinaryEncoder"
    )
    |> Code.compile_string()

    modified = Logflare.Backends.Adaptor.ClickHouseAdaptor.ShortIngester

    bytes = fn module -> IO.iodata_to_binary(module.encode_batch(logs, :log)) end
    expected = bytes.(Ingester)
    true = expected == bytes.(modified)
    :rand.seed(:exsss, {42, 21, 7})

    for round <- 0..9, {name, mod} <- Enum.shuffle(original: Ingester, integers: modified) do
      {us, words} =
        Task.async(fn ->
          :erlang.garbage_collect()

          {us, {data, binary}} =
            :timer.tc(fn ->
              data = mod.encode_batch(logs, :log)
              {data, IO.iodata_to_binary(data)}
            end)

          ^expected = binary
          {us, :erts_debug.flat_size(data)}
        end)
        |> Task.await(:infinity)

      IO.puts("prefix,#{name},#{round},#{us},#{words},#{byte_size(expected)}")
    end
  end
end

PrefixProbe.run(LogBench.prepared())
