# Pass the reference SELECT from cross.py. This runs outside the timers.
[sql] = System.argv()

{:ok, ch} =
  Ch.start_link(hostname: System.fetch_env!("CH_HOST"), database: "default", pool_size: 1)

pageview = fn i ->
  [
    1 + rem(i, 100),
    "pageview",
    "site#{rem(i, 100)}.example",
    "/articles/#{rem(i, 10_000)}",
    1_000_003 * i + 17,
    1_000_033 * div(i, 3) + 19,
    1_704_067_200 + rem(i, 86_400),
    elem({"Google", "Direct", "GitHub", "Bing"}, rem(i, 4)),
    elem({"US", "GB", "DE"}, rem(i, 3)),
    elem({"Chrome", "Safari", "Firefox", "Edge", "Other"}, rem(i, 5))
  ]
end

# Lambda occupies two bytes. The non-null strings occupy 127 or 128 bytes.
boundary = fn i ->
  [i, if(rem(i, 3) != 0, do: "λ" <> :binary.copy("x", 125 + rem(i, 2)))]
end

edge_sql = """
SELECT number, if(number % 3 = 0, NULL, concat('λ', repeat('x', 125 + number % 2)))
FROM numbers(10000)
"""

opts = [settings: [max_block_size: 4093], timeout: :infinity]

for {name, statement, count, expected} <- [
      {"pageviews", sql, 150_000, pageview},
      {"nullable UTF-8 strings", edge_sql, 10_000, boundary}
    ] do
  ordered = statement <> " ORDER BY number"

  check = fn rows, index ->
    Enum.reduce(rows, index, fn row, i ->
      ^row = expected.(i)
      i + 1
    end)
  end

  Ch.run(
    ch,
    fn conn ->
      ^count = check.(Ch.query!(conn, ordered, [], opts).rows, 0)

      ^count =
        Ch.stream(conn, ordered, [], opts)
        |> Enum.reduce(0, fn result, i -> check.(result.rows, i) end)

      IO.puts("Verified #{count} #{name} with Ch.query! and Ch.stream")
    end,
    timeout: :infinity
  )
end
