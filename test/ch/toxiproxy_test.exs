defmodule Ch.ToxiproxyTest do
  use ExUnit.Case, parameterize: [%{query_options: []}, %{query_options: [multipart: true]}]

  alias Mint.HTTP1, as: HTTP

  @moduletag :toxiproxy
  @moduletag capture_log: true

  @proxy_name "ch_test"
  @proxy_path "/proxies/#{@proxy_name}"
  @proxy_port 8475

  test "retries queries on stale connections across repeated outages", ctx do
    query_options = ctx[:query_options] || []

    proxy_request("POST", "/proxies", %{
      "name" => @proxy_name,
      "listen" => "0.0.0.0:#{@proxy_port}",
      "upstream" => "clickhouse:8123",
      "enabled" => true
    })

    on_exit(fn -> proxy_request("DELETE", @proxy_path) end)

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
      proxy_request("PATCH", @proxy_path, %{"enabled" => false})

      query =
        Task.async(fn ->
          Ch.query(conn, "SELECT {n:UInt8}", %{"n" => expected}, query_options)
        end)

      assert_receive {:disconnected, ^connection}, 5_000

      proxy_request("PATCH", @proxy_path, %{"enabled" => true})

      assert_receive {:connected, next_connection}, 5_000
      assert {:ok, %Ch.Result{rows: [[^expected]]}} = Task.await(query, 5_000)
      next_connection
    end)
  end

  defp proxy_request(method, path, data \\ nil) do
    headers = if data, do: [{"content-type", "application/json"}], else: []
    body = if data, do: Jason.encode!(data)

    result =
      with {:ok, conn} <-
             HTTP.connect(:http, "127.0.0.1", 8474,
               mode: :passive,
               transport_opts: [timeout: 2_000]
             ) do
        try do
          with {:ok, conn, ref} <- HTTP.request(conn, method, path, headers, body) do
            proxy_response(conn, ref, [])
          else
            {:error, _conn, reason} -> {:error, reason}
          end
        after
          HTTP.close(conn)
        end
      end

    case result do
      {:ok, status, _body} when status in 200..299 ->
        :ok

      {:ok, status, body} ->
        flunk("Toxiproxy #{method} #{path} returned #{status}: #{body}")

      {:error, reason} ->
        flunk("""
        Toxiproxy #{method} #{path} failed: #{inspect(reason)}
        Start the test services with `docker compose up -d`.
        """)
    end
  end

  defp proxy_response(conn, ref, events) do
    case HTTP.recv(conn, 0, 5_000) do
      {:ok, conn, batch} ->
        events = Enum.reverse(batch, events)

        if {:done, ref} in batch do
          {:status, ^ref, status} = List.keyfind(events, :status, 0)
          body = for {:data, ^ref, chunk} <- Enum.reverse(events), into: "", do: chunk
          {:ok, status, body}
        else
          proxy_response(conn, ref, events)
        end

      {:error, _conn, reason, _events} ->
        {:error, reason}
    end
  end
end
