defmodule Ch.OptionsTest do
  use ExUnit.Case, async: true
  alias NimbleOptions.ValidationError

  doctest Ch

  test "startup validator rejects malformed Ch options" do
    opts = [
      port: "8123",
      port: 8123.0,
      port: -1,
      port: 0,
      port: 65_536,
      port: nil,
      timeout: "15000",
      hostname: :localhost,
      scheme: "ftp",
      settings: 1
    ]

    for {key, value} <- opts do
      assert {:error, %ValidationError{key: ^key}} = Ch.validate_start_options([{key, value}])
    end
  end

  test "startup validator rejects unknown keys" do
    for {key, value} <- [pool_size: 1, url: "http://localhost:8123", repo: Example.Repo] do
      assert {:error, %ValidationError{key: [^key]}} = Ch.validate_start_options([{key, value}])
    end
  end

  test "startup validator and schema accept Ch options" do
    opts = [hostname: "localhost", timeout: 1_000]
    mixed_opts = [pool_size: 1] ++ opts
    ch_opts = Keyword.take(mixed_opts, Ch.start_option_keys())

    assert {:ok, ^opts} = Ch.validate_start_options(ch_opts)
    assert %NimbleOptions{} = schema = Ch.start_options_schema()
    assert {:ok, ^opts} = NimbleOptions.validate(opts, schema)
    assert Ch.start_option_keys() == Keyword.keys(schema.schema)
  end

  test "pool startup accepts options without validation" do
    opts = [pool_size: 1, max_lifetime: 60_000..120_000, pool_metadata: :value, port: nil]

    assert %{start: _} = Ch.child_spec(opts)
    assert {:ok, conn} = Ch.start_link(opts)
    assert %{rows: [[1]]} = Ch.query!(conn, "select 1")
  end

  test "query validator rejects unknown options" do
    for {key, value} <- [timeout: 1_000, multiprt: true, encode: false, repo: Example.Repo] do
      assert {:error, %ValidationError{key: [^key]}} = Ch.validate_query_options([{key, value}])
    end
  end

  test "query validator rejects malformed Ch options" do
    for {key, value} <- [
          database: nil,
          command: nil,
          decode: "false",
          headers: [{:accept, "text/plain"}],
          settings: %{1 => true},
          settings: [{"async_insert", 1, 2}]
        ] do
      assert {:error, %ValidationError{key: ^key}} = Ch.validate_query_options([{key, value}])
    end
  end

  test "validators return errors for non-keyword input" do
    for validate <- [&Ch.validate_start_options/1, &Ch.validate_query_options/1],
        opts <- [%{}, [1]] do
      assert {:error, %ValidationError{} = error} = validate.(opts)
      assert Exception.message(error) =~ "keyword list"
    end
  end

  test "redacts invalid credentials and header values in error messages" do
    for {key, value} <- [password: ["sensitive"], headers: [{:authorization, "sensitive"}]] do
      assert {:error, %ValidationError{key: ^key} = error} =
               Ch.validate_query_options([{key, value}])

      refute Exception.message(error) =~ "sensitive"
    end
  end

  test "query validator and schema accept Ch options" do
    opts = [decode: true, command: :select]
    mixed_opts = [timeout: 1_000] ++ opts
    ch_opts = Keyword.take(mixed_opts, Ch.query_option_keys())

    assert {:ok, ^opts} = Ch.validate_query_options(ch_opts)
    assert %NimbleOptions{} = schema = Ch.query_options_schema()
    assert {:ok, ^opts} = NimbleOptions.validate(opts, schema)
    assert Ch.query_option_keys() == Keyword.keys(schema.schema)
  end

  test "queries and streams accept options without validation" do
    conn = start_supervised!(Ch)
    opts = [timeout: 1_000, repo: Example.Repo, command: nil]

    assert {:ok, %Ch.Result{rows: [[1]]}} = Ch.query(conn, "SELECT 1", [], opts)
    assert %Ch.Result{rows: [[1]]} = Ch.query!(conn, "SELECT 1", [], opts)
    assert %Ch.Stream{opts: ^opts} = Ch.stream(conn, "SELECT 1", [], opts)
  end

  test "passes the pool name through for a named ownership checkout" do
    name = __MODULE__.NamedPool
    opts = [pool: DBConnection.Ownership, name: name]
    conn = start_supervised!({Ch, [ownership_mode: :manual] ++ opts})

    assert :ok = DBConnection.Ownership.ownership_checkout(conn, [])
    assert {:ok, %Ch.Result{rows: [[1]]}} = Ch.query(name, "SELECT 1", [], opts)
    assert %Ch.Stream{opts: ^opts} = Ch.stream(name, "SELECT 1", [], opts)
  end
end
