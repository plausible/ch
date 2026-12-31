defmodule Ch.OptionsTest do
  use ExUnit.Case, async: true

  doctest Ch

  test "startup validator rejects malformed Ch options" do
    opts = [
      port: "8123",
      port: 8123.0,
      port: -1,
      port: 0,
      port: 65_536,
      port: nil,
      worker_idle_timeout: -1,
      pool_size: 0,
      name: 123,
      transport_opts: :invalid,
      hostname: :localhost,
      scheme: "ftp",
      settings: 1
    ]

    for {key, value} <- opts do
      assert {:error, %ArgumentError{message: message}} =
               Ch.validate_start_options([{key, value}])

      assert message =~ inspect(key)
    end
  end

  test "startup validator rejects unknown keys" do
    for {key, value} <- [pool: :legacy, repo: Example.Repo] do
      assert {:error, %ArgumentError{message: message}} =
               Ch.validate_start_options([{key, value}])

      assert message =~ inspect(key)
    end
  end

  test "startup keys select Ch options from mixed options" do
    opts = [hostname: "localhost", pool_size: 1]
    mixed_opts = [custom: 1] ++ opts
    ch_opts = Keyword.take(mixed_opts, Ch.start_option_keys())

    assert {:ok, validated} = Ch.validate_start_options(ch_opts)
    assert Keyword.take(validated, Keyword.keys(opts)) == opts
  end

  test "startup applies the validated defaults and rejects invalid options" do
    assert {:ok, opts} = Ch.validate_start_options([])
    assert opts[:worker_idle_timeout] == 5_000
    assert opts[:pool_size] == 20
    assert opts[:url] == "http://localhost:8123"
    assert opts[:transport_opts] == []

    assert_raise ArgumentError, ~r/pool_size/, fn -> Ch.start_link(pool_size: 0) end
    assert_raise ArgumentError, ~r/unknown/, fn -> Ch.start_link(typo: true) end
  end

  test "query validator rejects unknown options" do
    for {key, value} <- [multipart: true, types: [:u8], encode: false, repo: Example.Repo] do
      assert {:error, %ArgumentError{message: message}} =
               Ch.validate_query_options([{key, value}])

      assert message =~ inspect(key)
    end
  end

  test "query validator rejects malformed Ch options" do
    for {key, value} <- [
          database: nil,
          timeout: -1,
          decode: "false",
          headers: [{:accept, "text/plain"}],
          settings: %{1 => true},
          settings: [{"async_insert", 1, 2}]
        ] do
      assert {:error, %ArgumentError{message: message}} =
               Ch.validate_query_options([{key, value}])

      assert message =~ inspect(key)
    end
  end

  test "validators return errors for non-keyword input" do
    for validate <- [&Ch.validate_start_options/1, &Ch.validate_query_options/1],
        opts <- [%{}, [1]] do
      assert {:error, %ArgumentError{message: message}} = validate.(opts)
      assert message =~ "keyword list"
    end
  end

  test "redacts invalid credentials and header values in error messages" do
    for {key, value} <- [password: ["sensitive"], headers: [{:authorization, "sensitive"}]] do
      assert {:error, %ArgumentError{message: message}} =
               Ch.validate_query_options([{key, value}])

      assert message =~ inspect(key)
      refute message =~ "sensitive"
    end
  end

  test "query keys select Ch options from mixed options" do
    opts = [decode: true, timeout: 1_000]
    mixed_opts = [custom: 1] ++ opts
    ch_opts = Keyword.take(mixed_opts, Ch.query_option_keys())

    assert {:ok, ^opts} = Ch.validate_query_options(ch_opts)
  end

  test "queries accept options without validation" do
    conn = start_supervised!(Ch)
    opts = [timeout: 1_000, repo: Example.Repo]

    assert {:ok, %Ch.Result{rows: [[1]]}} = Ch.query(conn, "SELECT 1", %{}, opts)
    assert %Ch.Result{rows: [[1]]} = Ch.query!(conn, "SELECT 1", %{}, opts)
  end

  test "accepts a registered pool name" do
    name = __MODULE__.NamedPool
    start_supervised!({Ch, name: name})
    assert {:ok, %Ch.Result{rows: [[1]]}} = Ch.query(name, "SELECT 1")
  end

  test "rejects URLs containing credentials even after configuration" do
    url = "https://user:sensitive@localhost:8443"
    assert {:error, error} = Ch.validate_start_options(url: url)
    refute Exception.message(error) =~ "sensitive"

    error =
      assert_raise ArgumentError, ~r/url/, fn ->
        Ch.start_link(configure: fn _ -> [url: url] end)
      end

    refute Exception.message(error) =~ "sensitive"
  end

  test "uses an HTTP endpoint with explicit overrides" do
    pool = start_supervised!({Ch, url: "https://localhost/", scheme: "http", port: 8123})
    assert %{rows: [[1]]} = Ch.query!(pool, "SELECT 1")
  end

  test "rejects list bindings before sending" do
    for query <- [&Ch.query/3, &Ch.query!/3] do
      assert_raise ArgumentError, ~r/map of SQL parameters/, fn ->
        query.(:no_pool, "SELECT {$0:UInt8}", [1])
      end
    end
  end
end
