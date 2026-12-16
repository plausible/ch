defmodule Ch.ConnectTest do
  use ExUnit.Case
  import ExUnit.CaptureLog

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
