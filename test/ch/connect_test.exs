defmodule Ch.ConnectTest do
  use ExUnit.Case
  import ExUnit.CaptureLog

  test "malformed Ch options fail before pool startup" do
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
      assert_raise ArgumentError, ~r/#{key}/, fn -> Ch.start_link([{key, value}]) end
      assert_raise ArgumentError, ~r/#{key}/, fn -> Ch.child_spec([{key, value}]) end
    end
  end

  test "unknown keys fail before pool startup" do
    for {key, value} <- [unknown_option: true, url: "http://localhost:8123", repo: Example.Repo] do
      assert_raise ArgumentError, ~r/#{key}/, fn -> Ch.start_link([{key, value}]) end
      assert_raise ArgumentError, ~r/#{key}/, fn -> Ch.child_spec([{key, value}]) end
    end
  end

  test "option checking accepts DBConnection options" do
    conn = start_supervised!({Ch, pool_size: 1, max_lifetime: 60_000..120_000})

    assert %{rows: [[1]]} = Ch.query!(conn, "select 1")
  end

  test "configure can consume custom startup options" do
    database = Ch.Test.database()

    configure = fn opts ->
      {database, opts} = Keyword.pop!(opts, :custom_database)
      Keyword.put(opts, :database, database)
    end

    conn = start_supervised!({Ch, custom_database: database, configure: configure})

    assert %{rows: [[^database]]} = Ch.query!(conn, "SELECT currentDatabase()")
  end

  @tag :slow
  test "retries to connect even with exceptions / exits / throws" do
    # See https://github.com/plausible/ch/issues/208
    bad_transport_opts = [sndbuf: nil]

    logs =
      capture_log(fn ->
        {:ok, conn} =
          Ch.start_link(database: Ch.Test.database(), transport_opts: bad_transport_opts)

        :timer.sleep(100)

        assert Process.alive?(conn)
      end)

    assert logs =~ "failed to connect: ** (ArgumentError) argument error"
  end
end
