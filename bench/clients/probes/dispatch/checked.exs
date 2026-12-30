defmodule CheckedBlocks do
  alias Ch.RowBinary, as: RB

  @compile inline: [put: 4]

  # The outer loop knows neither the row length nor the column names.
  def encode(rows, types, mode), do: rows(rows, types, mode, <<>>)
  defp rows([row | rest], types, mode, bin), do: fields(row, types, rest, types, mode, bin)
  defp rows([], _, _, bin), do: bin
  defp fields([], [], rest, types, mode, bin), do: rows(rest, types, mode, bin)

  defp fields([v | vs], [t | ts], rest, types, mode, bin) do
    fields(vs, ts, rest, types, mode, put(bin, t, v, mode))
  end

  defp put(bin, t, s, _) when t in [:string, :binary] and is_binary(s) and byte_size(s) < 128,
    do: <<bin::binary, byte_size(s), s::binary>>

  defp put(bin, :u64, u, _) when is_integer(u) and u >= 0 and u <= 0xFFFFFFFFFFFFFFFF,
    do: <<bin::binary, u::little-64>>

  defp put(bin, :u32, u, _) when is_integer(u) and u >= 0 and u <= 0xFFFFFFFF,
    do: <<bin::binary, u::little-32>>

  # Match Ch's reverse fold order, limiting recursion to small maps.
  defp put(bin, {:map, :string, :string}, m, :maps) when is_map(m) and map_size(m) < 128,
    do: entries(:maps.next(:maps.iterator(m)), <<bin::binary, map_size(m)>>)

  defp put(bin, type, value, _) do
    case RB.encode(type, value) do
      byte when is_integer(byte) -> <<bin::binary, byte>>
      data when is_binary(data) -> <<bin::binary, data::binary>>
      data -> <<bin::binary, IO.iodata_to_binary(data)::binary>>
    end
  end

  defp entries(:none, bin), do: bin

  defp entries({k, v, iter}, bin) do
    bin = entries(:maps.next(iter), bin)

    case {k, v} do
      {k, v} when is_binary(k) and byte_size(k) < 128 and is_binary(v) and byte_size(v) < 128 ->
        <<bin::binary, byte_size(k), k::binary, byte_size(v), v::binary>>

      _ ->
        bin |> put(:string, k, :maps) |> put(:string, v, :maps)
    end
  end
end
