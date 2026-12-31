defmodule Ch.HTTP.Response do
  @moduledoc false
  alias Ch.{Result, RowBinary}

  def decode(status, headers, data, decode?) do
    cond do
      status != 200 ->
        {:error, Ch.Error.new(status, headers, decompress(data, headers))}

      decode? and header(headers, "x-clickhouse-format") == "RowBinaryWithNamesAndTypes" ->
        case decompress(data, headers) do
          "" ->
            raw_result(headers, data)

          bytes ->
            [columns, types | rows] = RowBinary.decode_names_and_types_and_rows(bytes)

            {:ok,
             %Result{
               columns: columns,
               types: types,
               rows: rows,
               num_rows: length(rows),
               headers: headers
             }}
        end

      true ->
        raw_result(headers, data)
    end
  end

  defp raw_result(headers, data) do
    {:ok, %Result{headers: headers, data: data, num_rows: written_rows(headers)}}
  end

  defp written_rows(headers) do
    with summary when is_binary(summary) <- header(headers, "x-clickhouse-summary"),
         {:ok, %{"written_rows" => count}} when is_binary(count) <- Jason.decode(summary),
         {n, ""} when n > 0 <- Integer.parse(count) do
      n
    else
      _ -> nil
    end
  end

  defp header(headers, name), do: :proplists.get_value(name, headers, nil)

  defp decompress(data, headers) do
    encoding = header(headers, "content-encoding")

    cond do
      encoding in [nil, "identity"] -> IO.iodata_to_binary(data)
      IO.iodata_length(data) == 0 -> ""
      encoding == "gzip" -> :zlib.gunzip(data)
      encoding == "zstd" -> decompress_zstd(data)
      true -> raise ArgumentError, "unsupported content encoding: #{inspect(encoding)}"
    end
  end

  if Code.ensure_loaded?(:zstd) do
    defp decompress_zstd(data), do: IO.iodata_to_binary(:zstd.decompress(data))
  else
    defp decompress_zstd(_data),
      do: raise(ArgumentError, "Zstd decoding requires OTP 28 or later")
  end
end
