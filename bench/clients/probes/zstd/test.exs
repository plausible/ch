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

  for {rows, level, n} <- [
        {[[0, "one"]], 1, 512},
        {[[1, nil], [2, ""], [3, :binary.copy("a", 127)], [4, :binary.copy("b", 128)]], 3, 2},
        {[[5, large], [6, "λ"]], 1, 1},
        {for(i <- 1..10_001, do: [i, Integer.to_string(i)]), 3, 2048}
      ] do
    count = length(rows)
    %Ch.Result{num_rows: ^count} = ZstdBody.insert!(conn, sql, rows, types, level, n)
    ^rows = Ch.query!(conn, "SELECT * FROM #{name} ORDER BY id", [], types: types).rows
    Ch.query!(conn, "TRUNCATE TABLE #{name} SYNC")
    IO.puts("Verified #{count} rows, level #{level}, #{n} per block")
  end
after
  Ch.query!(conn, "DROP TABLE #{name} SYNC")
  IO.puts("dropped #{name}")
end
