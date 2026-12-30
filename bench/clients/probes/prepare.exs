Code.require_file("pageviews.exs", __DIR__)

defmodule PrepareBench do
  use GenServer
  @schema Pageviews.schema()
  @types Pageviews.types()
  def init(what), do: {:ok, what}

  def handle_call({:insert, _, columns, schema}, {caller, _}, what) do
    start = System.monotonic_time(:microsecond)

    if what == :build do
      n = Natch.Block.build_block(columns, schema) |> Natch.Native.block_row_count()
      true = n > 0
    end

    send(caller, {:phase, start, System.monotonic_time(:microsecond)})
    {:reply, :ok, what}
  end

  defp tx(:ch, rows, _) do
    start = System.monotonic_time(:microsecond)
    data = Ch.RowBinary.encode_rows(rows, @types)
    mid = System.monotonic_time(:microsecond)
    vec = :erlang.iolist_to_iovec(data)
    stop = System.monotonic_time(:microsecond)
    true = IO.iodata_length(vec) > 0
    [mid - start, stop - mid, stop - start]
  end

  defp tx(:local, cols, _) do
    {us, n} =
      :timer.tc(fn ->
        Natch.Block.build_block(cols, @schema) |> Natch.Native.block_row_count()
      end)

    true = n > 0
    [0, us, us]
  end

  defp tx(_, cols, pid) do
    start = System.monotonic_time(:microsecond)
    :ok = Natch.insert_cols!(pid, "offline", cols, @schema)
    stop = System.monotonic_time(:microsecond)

    receive do
      {:phase, mid, done} -> [mid - start, done - mid, stop - start]
    end
  end

  def run(what, n) do
    vals = Pageviews.input(what, n)
    {:ok, pid} = GenServer.start_link(__MODULE__, what)
    tx(what, vals, pid)

    for i <- 1..11 do
      res = tx(what, vals, pid)
      IO.puts(Enum.join([what, n, i | res], ","))
    end

    GenServer.stop(pid)
  end

  def check do
    vals = Pageviews.input(:ch, 150_000)
    true = Pageviews.pack(vals) == IO.iodata_to_binary(Ch.RowBinary.encode_rows(vals, @types))
  end

  def encode(n, receiver, mode) do
    vals = Pageviews.input(:ch, n)

    1 =
      :erlang.trace(self(), true, [:garbage_collection, :monotonic_timestamp, {:tracer, receiver}])

    for i <- 0..12 do
      start = System.monotonic_time()

      data =
        if mode == :ch, do: Ch.RowBinary.encode_rows(vals, @types), else: Pageviews.pack(vals)

      mid = System.monotonic_time()
      vec = :erlang.iolist_to_iovec(data)
      stop = System.monotonic_time()
      send(receiver, {:sample, i, start, mid, stop, IO.iodata_length(vec)})
    end

    :erlang.trace(self(), false, [:all])
    ref = :erlang.trace_delivered(self())

    receive do
      {:trace_delivered, _, ^ref} -> send(receiver, :end_trace)
    end
  end

  defp ms(t), do: System.convert_time_unit(t, :native, :microsecond) / 1000

  def collect(gcs, prev, samples) do
    receive do
      {:trace_ts, _, type, _, ts} when type in [:gc_minor_start, :gc_major_start] ->
        collect(gcs, ts, samples)

      {:trace_ts, _, type, _, ts} when type in [:gc_minor_end, :gc_major_end] ->
        collect([{prev, ts, type} | gcs], nil, samples)

      {:sample, i, a, b, c, size} ->
        collect(gcs, prev, [{i, a, b, c, size} | samples])

      :end_trace ->
        for {i, a, b, c, size} <- Enum.reverse(samples) do
          events = Enum.filter(gcs, fn {s, t, _} -> s >= a and t <= b end)
          time = Enum.sum(for {s, t, _} <- events, do: t - s)
          major = Enum.count(events, fn {_, _, t} -> t == :gc_major_end end)

          IO.puts(
            Enum.join(
              [i, size, ms(b - a), ms(c - b), ms(time), ms(b - a - time), length(events), major],
              ","
            )
          )
        end
    after
      30000 -> raise "timeout"
    end
  end
end

case System.argv() do
  ["handoff"] ->
    for n <- [10000, 150_000], mode <- [:build, :empty, :local, :ch] do
      Task.async(fn -> PrepareBench.run(mode, n) end) |> Task.await(:infinity)
    end

  ["gc"] ->
    true = Task.async(&PrepareBench.check/0) |> Task.await(30000)
    receiver = self()

    for mode <- [:next, :ch, :next] do
      IO.puts(mode)
      spawn_link(fn -> PrepareBench.encode(150_000, receiver, mode) end)
      PrepareBench.collect([], nil, [])
    end
end
