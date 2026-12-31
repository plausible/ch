defmodule Ch.ConnectTest do
  use ExUnit.Case

  test "configure can consume custom startup options" do
    database = Ch.Test.database()

    configure = fn opts ->
      {database, opts} = Keyword.pop!(opts, :custom_database)
      Keyword.put(opts, :database, database)
    end

    conn = start_supervised!({Ch, custom_database: database, configure: configure})

    assert %{rows: [[^database]]} = Ch.query!(conn, "SELECT currentDatabase()")
  end

  test "connection setup failures leave the lazy pool alive" do
    pool = start_supervised!({Ch, transport_opts: [sndbuf: nil]})
    assert {:error, %ArgumentError{}} = Ch.query(pool, "SELECT 1")
    assert Process.alive?(pool)
  end
end
