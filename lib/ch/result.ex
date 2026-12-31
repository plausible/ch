defmodule Ch.Result do
  @moduledoc """
  The result of a successful query.
  """

  defstruct [:num_rows, :columns, :types, :rows, :headers, :data]

  @typedoc """
  ## Fields

    * `:columns` - A list of column names.
    * `:types` - ClickHouse type names as strings in column order. Available for decoded
      `RowBinaryWithNamesAndTypes` responses and `nil` otherwise.
    * `:rows` - Decoded rows, or `nil` for raw or empty responses.
    * `:num_rows` - The number of decoded rows or the positive written-row count from ClickHouse.
    * `:headers` - The HTTP response headers.
    * `:data` - The raw response as iodata, when available.

  When Ch decodes a `RowBinaryWithNamesAndTypes` response, it copies the strings in
  `:columns` and `:types`. Some binary values in `:rows` can share the response
  buffer, so holding on to one value can keep the entire buffer alive. Use
  `:binary.copy/1` on values you plan to keep after discarding the result.
  """
  @type t :: %__MODULE__{
          num_rows: non_neg_integer | nil,
          columns: [String.t()] | nil,
          types: [String.t()] | nil,
          rows: [[term]] | nil,
          headers: Mint.Types.headers(),
          data: iodata | nil
        }

  @doc false
  def decode(status, headers, data, decode?) do
    cond do
      status != 200 ->
        {:error, Ch.Error.new(status, headers, decompress(data, headers))}

      decode? and header(headers, "x-clickhouse-format") == "RowBinaryWithNamesAndTypes" and
          data != [] ->
        case decompress(data, headers) do
          "" ->
            {:ok, %__MODULE__{headers: headers, data: data}}

          bytes ->
            [columns, types | rows] = Ch.RowBinary.decode_names_and_types_and_rows(bytes)

            {:ok,
             %__MODULE__{
               columns: columns,
               types: types,
               rows: rows,
               num_rows: length(rows),
               headers: headers
             }}
        end

      true ->
        {:ok, %__MODULE__{headers: headers, data: data, num_rows: written_rows(headers)}}
    end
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

  defp header(headers, key) do
    with {_, value} <- List.keyfind(headers, key, 0), do: value
  end

  defp decompress([], _headers), do: ""

  defp decompress(data, headers) do
    case header(headers, "content-encoding") do
      nil -> IO.iodata_to_binary(data)
      "identity" -> IO.iodata_to_binary(data)
      "gzip" -> :zlib.gunzip(data)
      "zstd" -> decompress_zstd(data)
      other -> raise ArgumentError, "unsupported content encoding: #{inspect(other)}"
    end
  end

  if Code.ensure_loaded?(:zstd) do
    defp decompress_zstd(data), do: IO.iodata_to_binary(:zstd.decompress(data))
  else
    defp decompress_zstd(_data),
      do: raise(ArgumentError, "Zstd decoding requires OTP 28 or later")
  end
end
