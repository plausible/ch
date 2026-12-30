defmodule Pageviews do
  @schema [
    site_id: :uint64,
    name: :string,
    hostname: :string,
    pathname: :string,
    user_id: :uint64,
    session_id: :uint64,
    ts: :uint32,
    referrer_source: :string,
    country_code: :string,
    browser: :string
  ]
  @types [:u64, :string, :string, :string, :u64, :u64, :u32, :string, :string, :string]

  def types, do: @types
  def schema, do: @schema

  def ddl,
    do:
      "site_id UInt64, name String, hostname String, pathname String, user_id UInt64, session_id UInt64, ts UInt32, referrer_source String, country_code String, browser String"

  defp pageview(i) do
    [
      1 + rem(i, 100),
      "pageview",
      "site#{rem(i, 100)}.example",
      "/articles/#{rem(i, 10000)}",
      1_000_003 * i + 17,
      1_000_033 * div(i, 3) + 19,
      1_704_067_200 + rem(i, 86_400),
      elem({"Google", "Direct", "GitHub", "Bing"}, rem(i, 4)),
      elem({"US", "GB", "DE"}, rem(i, 3)),
      elem({"Chrome", "Safari", "Firefox", "Edge", "Other"}, rem(i, 5))
    ]
  end

  def input(mode, n) do
    rows = for i <- 0..(n - 1), do: pageview(i)

    if mode == :ch do
      rows
    else
      Map.new(Enum.with_index(Keyword.keys(@schema)), fn {key, i} ->
        {key, Enum.map(rows, &Enum.at(&1, i))}
      end)
    end
  end

  def pack(rows) do
    Enum.reduce(rows, <<>>, fn [site, name, host, path, user, session, ts, ref, country, browser],
                               acc ->
      <<acc::binary, site::64-little, byte_size(name), name::binary, byte_size(host),
        host::binary, byte_size(path), path::binary, user::64-little, session::64-little,
        ts::32-little, byte_size(ref), ref::binary, byte_size(country), country::binary,
        byte_size(browser), browser::binary>>
    end)
  end
end
