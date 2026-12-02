defmodule Ch.ToxiproxyTest do
  use ExUnit.Case, parameterize: [%{query_options: []}, %{query_options: [multipart: true]}]

  @moduletag :toxiproxy
  @moduletag capture_log: true

  @proxy_name "ch_test"
  @proxy_path "/proxies/#{@proxy_name}"
  @proxy_port 8475

  test "retries queries on stale connections across repeated outages", ctx do
    query_options = ctx[:query_options] || []

    proxy_request(:post, "/proxies", %{
      "name" => @proxy_name,
      "listen" => "0.0.0.0:#{@proxy_port}",
      "upstream" => "clickhouse:8123",
      "enabled" => true
    })

    on_exit(fn -> proxy_request(:delete, @proxy_path) end)

    conn =
      start_supervised!(
        {Ch,
         hostname: "127.0.0.1",
         port: @proxy_port,
         idle_limit: 0,
         backoff_min: 25,
         backoff_max: 100,
         connection_listeners: [self()]}
      )

    assert_receive {:connected, connection}, 5_000

    Enum.reduce([4, 6], connection, fn expected, connection ->
      proxy_request(:patch, @proxy_path, %{"enabled" => false})

      query =
        Task.async(fn ->
          Ch.query(conn, "SELECT {n:UInt8}", %{"n" => expected}, query_options)
        end)

      assert_receive {:disconnected, ^connection}, 5_000

      proxy_request(:patch, @proxy_path, %{"enabled" => true})

      assert_receive {:connected, next_connection}, 5_000
      assert {:ok, %Ch.Result{rows: [[^expected]]}} = Task.await(query, 5_000)
      next_connection
    end)
  end

  defp proxy_request(method, path, data \\ nil) do
    url = ~c"http://127.0.0.1:8474#{path}"

    request =
      if data do
        {url, [], ~c"application/json", Jason.encode!(data)}
      else
        {url, []}
      end

    case :httpc.request(method, request, [connect_timeout: 2_000, timeout: 5_000],
           body_format: :binary
         ) do
      {:ok, {{_, status, _}, _, _}} when status in 200..299 ->
        :ok

      {:ok, {{_, status, _}, _, body}} ->
        flunk("Toxiproxy #{method} #{path} returned #{status}: #{body}")

      {:error, reason} ->
        flunk("""
        Toxiproxy #{method} #{path} failed: #{inspect(reason)}
        Start the test services with `docker compose up -d`.
        """)
    end
  end
end
