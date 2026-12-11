defmodule Ch.OptionsTest do
  use ExUnit.Case, async: true

  test "rejects unknown options at each query entry point" do
    for run <- [&Ch.query/4, &Ch.query!/4, &Ch.stream/4],
        {key, value} <- [multiprt: true, encode: false, repo: Example.Repo] do
      assert_raise ArgumentError, ~r/#{key}/, fn ->
        run.(:unused_pool, "SELECT 1", [], [{key, value}])
      end
    end
  end

  test "rejects malformed Ch options before checkout" do
    for {key, value} <- [
          database: nil,
          command: nil,
          decode: "false",
          headers: [{:accept, "text/plain"}],
          settings: %{1 => true},
          settings: [{"async_insert", 1, 2}]
        ] do
      assert_raise ArgumentError, ~r/#{key}/, fn ->
        Ch.query(:unused_pool, "SELECT 1", %{}, [{key, value}])
      end
    end
  end

  test "redacts invalid credentials and header values" do
    for {key, value} <- [password: ["sensitive"], headers: [{:authorization, "sensitive"}]] do
      error =
        assert_raise ArgumentError, ~r/#{key}/, fn ->
          Ch.query(:unused_pool, "SELECT 1", %{}, [{key, value}])
        end

      refute Exception.message(error) =~ "sensitive"
    end
  end

  test "passes DBConnection options through" do
    conn = start_supervised!({Ch, database: Ch.Test.database()})
    opts = [timeout: 1_000, decode: true]

    assert {:ok, %Ch.Result{rows: [[1]]}} = Ch.query(conn, "SELECT 1", %{}, opts)
    assert %Ch.Stream{opts: ^opts} = Ch.stream(conn, "SELECT 1", %{}, opts)
  end

  test "passes the pool name through for a named ownership checkout" do
    name = __MODULE__.NamedPool
    opts = [pool: DBConnection.Ownership, name: name]
    conn = start_supervised!({Ch, [ownership_mode: :manual] ++ opts})

    assert :ok = DBConnection.Ownership.ownership_checkout(conn, [])
    assert {:ok, %Ch.Result{rows: [[1]]}} = Ch.query(name, "SELECT 1", %{}, opts)
    assert %Ch.Stream{opts: ^opts} = Ch.stream(name, "SELECT 1", %{}, opts)

    assert_raise ArgumentError, ~r/:name/, fn ->
      Ch.stream(:unused_pool, "SELECT 1", %{}, name: name)
    end
  end

  test "validates option keys when a custom pool is specified" do
    opts = [pool: Example.CustomPool, pool_metadata: :value]

    assert_raise ArgumentError, ~r/pool_metadata/, fn -> Ch.child_spec(opts) end

    assert_raise ArgumentError, ~r/pool_metadata/, fn ->
      Ch.stream(:unused_pool, "SELECT 1", %{}, opts)
    end
  end
end
