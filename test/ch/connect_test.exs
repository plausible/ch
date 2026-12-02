defmodule Ch.ConnectTest do
  use ExUnit.Case
  import ExUnit.CaptureLog

  test "invalid ports fail before pool startup" do
    for port <- ["8123", 8123.0, -1, 0, 65_536] do
      assert_raise ArgumentError, ~r/:port/, fn -> Ch.start_link(port: port) end
      assert_raise ArgumentError, ~r/:port/, fn -> Ch.child_spec(port: port) end
    end
  end

  test "unknown keys fail before pool startup" do
    assert_raise ArgumentError, ~r/:hostame/, fn -> Ch.start_link(hostame: "localhost") end
    assert_raise ArgumentError, ~r/:hostame/, fn -> Ch.child_spec(hostame: "localhost") end
  end

  test "option checking accepts DBConnection options and uses the first value for each key" do
    conn =
      start_supervised!(
        {Ch, pool_size: 1, max_lifetime: 60_000..120_000, port: nil, port: "8123"}
      )

    assert %{rows: [[1]]} = Ch.query!(conn, "select 1")
  end

  test "checks Ecto Repo startup options" do
    opts = [
      repo: Example.Repo,
      otp_app: :ch,
      telemetry_prefix: [:example, :repo],
      label: Example.Repo,
      adapter: Ecto.Adapters.ClickHouse,
      log: false,
      stacktrace: true,
      migration_source: "example_migrations"
    ]

    conn = start_supervised!({Ch, opts})
    assert %{rows: [[1]]} = Ch.query!(conn, "select 1")

    assert_raise ArgumentError, ~r/:hostame/, fn ->
      Ch.child_spec(Keyword.put(opts, :hostame, "localhost"))
    end
  end

  test "configure can normalize the port" do
    conn =
      start_supervised!(
        {Ch,
         port: "8123",
         configure: fn opts -> Keyword.update!(opts, :port, &String.to_integer/1) end}
      )

    assert %{rows: [[1]]} = Ch.query!(conn, "select 1")
  end

  test "accepts an endpoint URL with explicit connection option overrides" do
    conn =
      start_supervised!(
        {Ch,
         url: "https://does-not-exist.invalid:1/",
         scheme: "http",
         hostname: "127.0.0.1",
         port: 8123}
      )

    assert %{rows: [[1]]} = Ch.query!(conn, "select 1")
  end

  test "configure can supply a connection URL" do
    {:ok, listener} = :gen_tcp.listen(0, [:binary, active: false, ip: {127, 0, 0, 1}])
    {:ok, port} = :inet.port(listener)

    start_supervised!({Ch, configure: &Keyword.put(&1, :url, "http://127.0.0.1:#{port}")})

    assert {:ok, _socket} = :gen_tcp.accept(listener, 1_000)
  end

  test "invalid endpoint URLs fail before pool startup" do
    for url <- [
          "http://",
          "http://localhost:wrong",
          "http://localhost:65536",
          "tcp://localhost:8123",
          "http://localhost/default",
          "http://localhost?setting=1",
          "http://localhost#fragment"
        ] do
      assert_raise ArgumentError, ~r/:url/, fn -> Ch.child_spec(url: url) end
    end

    for url <- [
          "http://user:some-password@localhost:8123",
          <<"http://user:some-password@localhost/", 255>>
        ] do
      error = assert_raise ArgumentError, ~r/:url/, fn -> Ch.start_link(url: url) end

      refute Exception.message(error) =~ "some-password"
    end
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
