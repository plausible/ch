Code.require_file("insert.exs", __DIR__)

{:ok, conn} =
  Ch.start_link(
    hostname: System.fetch_env!("CH_HOST"),
    port: 8123,
    database: "default",
    pool_size: 1
  )

name = "ch_zbench_" <> Base.encode16(:crypto.strong_rand_bytes(8), case: :lower)
Ch.query!(conn, "CREATE TABLE #{name} (id UInt64, s Nullable(String)) ENGINE=Memory")
IO.puts("scratch #{name}")

try do
  sql = "INSERT INTO #{name} SETTINGS async_insert=0 FORMAT RowBinary"
  types = [:u64, {:nullable, :binary}]
  large = :rand.bytes(300_000)

  # A target of 1 KiB learns to take 128 eight-byte rows after the first 64,
  # then one large row per block. The first wide block can exceed the target.
  tiny = List.duplicate(<<0::64>>, 192)
  wide = List.duplicate(:binary.copy("x", 2048), 130)
  adapt = fn rows -> ZstdBody.blocks(rows, &Function.identity/1, {:bytes, 1024}) end
  [] = Enum.to_list(adapt.([]))
  [512, 1024, 262_144, 2048, 2048] = Enum.map(adapt.(tiny ++ wide), &byte_size/1)

  changing =
    for i <- 1..500 do
      [
        i,
        cond do
          i == 91 -> large
          i in 201..410 -> :binary.copy("x", 2048)
          rem(i, 9) == 0 -> nil
          true -> "λ"
        end
      ]
    end

  %Ch.Result{num_rows: 500} = ZstdBody.insert!(conn, sql, changing, types)
  ^changing = Ch.query!(conn, "SELECT * FROM #{name} ORDER BY id", [], types: types).rows
  Ch.query!(conn, "TRUNCATE TABLE #{name} SYNC")
  IO.puts("Verified adaptive default with mixed widths")

  for {rows, level, n} <- [
        {changing, 1, {:bytes, 65536}},
        {changing, 3, {:bytes, 1024}},
        {[[0, "one"]], 1, 512},
        {[[1, nil], [2, ""], [3, :binary.copy("a", 127)], [4, :binary.copy("b", 128)]], 3, 2},
        {[[5, large], [6, "λ"]], 1, 1},
        {for(i <- 1..10_001, do: [i, Integer.to_string(i)]), 3, 2048}
      ] do
    count = length(rows)
    %Ch.Result{num_rows: ^count} = ZstdBody.insert!(conn, sql, rows, types, level, n)
    ^rows = Ch.query!(conn, "SELECT * FROM #{name} ORDER BY id", [], types: types).rows
    Ch.query!(conn, "TRUNCATE TABLE #{name} SYNC")
    IO.puts("Verified #{count} rows, level #{level}, #{inspect(n)} per block")
  end
after
  Ch.query!(conn, "DROP TABLE #{name} SYNC")
  IO.puts("dropped #{name}")
end
