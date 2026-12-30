# From bench/clients, using the same Ch source for both variants.
Code.require_file("probes/pageviews.exs")

defmodule Guards do
  import Bitwise

  for bits <- [16, 32, 64, 128, 256], sign <- [:u, :i] do
    type = :"#{sign}#{bits}"
    lower = if sign == :i, do: -(1 <<< (bits - 1)), else: 0
    upper = if sign == :i, do: (1 <<< (bits - 1)) - 1, else: (1 <<< bits) - 1
    direct = :"range_#{type}"
    shift = :"shift_#{type}"
    def check(:range, unquote(type), values), do: unquote(direct)(values, 0)
    def check(:shift, unquote(type), values), do: unquote(shift)(values, 0)

    defp unquote(direct)([x | xs], n)
         when is_integer(x) and x >= unquote(lower) and x <= unquote(upper),
         do: unquote(direct)(xs, n + 1)

    defp unquote(direct)([], n), do: n

    if sign == :u do
      defp unquote(shift)([x | xs], n) when is_integer(x) and :erlang.bsr(x, unquote(bits)) == 0,
        do: unquote(shift)(xs, n + 1)
    else
      defp unquote(shift)([x | xs], n)
           when is_integer(x) and :erlang.bsr(x, unquote(bits - 1)) in [0, -1],
           do: unquote(shift)(xs, n + 1)
    end

    defp unquote(shift)([], n), do: n
  end
end

defmodule RangeProbe do
  @compile {:no_warn_undefined, [WithRanges, WithShifts]}
  import Bitwise

  defp replace(source, from, to) do
    [a, b] = String.split(source, from)
    a <> to <> b
  end

  def compile_variants do
    src = File.read!("../../lib/ch/row_binary.ex")
    original = replace(src, "defmodule Ch.RowBinary do", "defmodule WithRanges do")

    shifted =
      src
      |> replace("defmodule Ch.RowBinary do", "defmodule WithShifts do")
      |> replace("u >= 0 and u <= unquote(unsigned_max)", ":erlang.bsr(u, unquote(size)) == 0")
      |> replace(
        "i >= unquote(signed_min) and i <= unquote(signed_max)",
        ":erlang.bsr(i, unquote(size - 1)) in [0, -1]"
      )
      |> String.replace(~r/^    (?:unsigned_max|signed_min|signed_max) = .*$/m, "")

    [{WithRanges, _}] = Code.compile_string(original)
    [{WithShifts, _}] = Code.compile_string(shifted)
  end

  defp output(m, t, x) do
    {:ok, m.encode(t, x)}
  rescue
    e -> {:error, e.__struct__, Exception.message(e)}
  end

  defp verify do
    cases =
      for bits <- [16, 32, 64, 128, 256], sign <- [:u, :i] do
        t = :"#{sign}#{bits}"
        min = if sign == :u, do: 0, else: -(1 <<< (bits - 1))
        max = if sign == :u, do: (1 <<< bits) - 1, else: (1 <<< (bits - 1)) - 1

        xs =
          [
            min - 1,
            min,
            min + 1,
            max - 1,
            max,
            max + 1,
            -1,
            0,
            1,
            1 <<< (bits + 1),
            1 <<< 4096,
            -(1 <<< 4096),
            nil,
            1.0,
            :atom,
            [],
            <<0>>
          ] ++
            for _ <- 1..2_000, do: :rand.uniform(1 <<< (bits + 2)) - (1 <<< (bits + 1))

        for x <- xs do
          expected = output(Ch.RowBinary, t, x)
          ^expected = output(WithRanges, t, x)
          ^expected = output(WithShifts, t, x)
          valid = is_nil(x) or (is_integer(x) and x >= min and x <= max)
          ^valid = match?({:ok, _}, expected)
        end

        length(xs)
      end

    IO.puts("checked,#{Enum.sum(cases)}")
  end

  defp sample(label, shape, fun) do
    expected = fun.(:range)

    for i <- 0..15, mode <- Enum.shuffle([:range, :shift]) do
      :erlang.garbage_collect()
      {us, out} = :timer.tc(fun, [mode])
      ^expected = out
      IO.puts("sample,#{label},#{shape},#{i},#{mode},#{us}")
    end
  end

  defp guard_case(t, shape, values) do
    sample(:guard, "#{t}_#{shape}", fn mode ->
      for _ <- 1..32, do: Guards.check(mode, t, values)
    end)
  end

  defp encode_case(shape, types, rows) do
    blocks = Enum.chunk_every(rows, 1536)

    sample(:wire, shape, fn mode ->
      m = if mode == :range, do: WithRanges, else: WithShifts
      Enum.map(blocks, fn b -> IO.iodata_to_binary(m.encode_rows(b, types)) end)
    end)
  end

  def main do
    :rand.seed(:exsss, {5, 12, 41})
    compile_variants()
    verify()

    IO.puts(
      "runtime,#{System.version()},#{System.otp_release()},#{:erlang.system_info(:wordsize)}"
    )

    for {t, shape, gen} <- [
          {:u32, :small, &(&1 * 74_623)},
          {:u64, :small, &(&1 * 1_000_003)},
          {:i64, :small, &(&1 - 16_384)},
          {:u64, :big, &((1 <<< 63) + &1)},
          {:i64, :big, &(1_704_067_200_000_000_000 + &1)},
          {:i64, :negative, &(-(1 <<< 62) - &1)},
          {:u128, :big, &((1 <<< 127) + &1)},
          {:i256, :big, &(-(1 <<< 250) + &1)}
        ] do
      guard_case(t, shape, Enum.map(1..32768, gen))
    end

    encode_case(:pageviews, Pageviews.types(), Pageviews.input(:ch, 150_000))
    types = [:u64, :u64, :i64, :i64]
    encode_case(:small, types, for(i <- 1..150_000, do: [i, i * 1_000_003, -i, i]))

    encode_case(
      :big,
      types,
      for(
        i <- 1..150_000,
        do: [(1 <<< 63) + i, (1 <<< 64) - i, -(1 <<< 62) - i, 1_704_067_200_000_000_000 + i]
      )
    )
  end
end

if System.argv() == [], do: RangeProbe.main()
