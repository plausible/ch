defmodule Ch.Connection do
  @moduledoc false
  @behaviour NimblePool
  require Logger
  alias Mint.HTTP1
  alias Ch.HTTP

  def start_link(opts) do
    idle = Keyword.get(opts, :worker_idle_timeout, 5_000)

    config = %{
      endpoint: endpoint(opts),
      transport_opts: Keyword.get(opts, :transport_opts, []),
      defaults: Keyword.take(opts, [:database, :username, :password, :settings])
    }

    NimblePool.start_link(
      worker: {__MODULE__, config},
      name: opts[:name],
      pool_size: Keyword.get(opts, :pool_size, 20),
      worker_idle_timeout: if(idle != :infinity, do: idle),
      lazy: true
    )
  end

  defp endpoint(opts) do
    uri = URI.parse(Keyword.get(opts, :url, "http://localhost:8123"))

    scheme =
      case opts[:scheme] || uri.scheme do
        "http" -> :http
        "https" -> :https
      end

    {scheme, opts[:hostname] || uri.host, opts[:port] || uri.port}
  end

  def query(pool, body, params, opts) do
    timeout = Keyword.get(opts, :timeout, 30_000)
    deadline = HTTP.to_deadline(timeout)

    NimblePool.checkout!(
      pool,
      :request,
      fn from, {conn, config} ->
        {path, headers} = HTTP.prepare(params, opts, config.defaults)

        with {:ok, conn} <- connect(conn, from, config, deadline),
             :ok <- set_send_timeout(conn, config, deadline),
             {:ok, conn, status, headers, data} <-
               HTTP.request(conn, path, headers, body, deadline) do
          conn = check_server(conn, headers)
          {{:ok, status, headers, data}, conn}
        else
          {:error, _conn, reason} -> {{:error, reason}, :discard}
          {:error, reason} -> {{:error, reason}, :discard}
        end
      end,
      timeout
    )
  catch
    :exit, {:timeout, {NimblePool, :checkout, [^pool]}} ->
      {:error, Mint.TransportError.exception(reason: :timeout)}
  end

  # A failed probe can only replace an idle socket. Once request/5 starts,
  # a lost response could mean an INSERT was committed, so never replay it.
  defp connect(conn, from, config, deadline) when not is_nil(conn) do
    case HTTP1.recv(conn, 0, 0) do
      {:error, conn, %Mint.TransportError{reason: :timeout}, []} ->
        {:ok, conn}

      _ ->
        HTTP1.close(conn)
        connect(nil, from, config, deadline)
    end
  end

  defp connect(nil, {owner, _} = from, config, deadline) do
    {scheme, host, port} = config.endpoint
    opts = config.transport_opts
    timeout = min(HTTP.to_timeout(deadline), Keyword.get(opts, :timeout, :infinity))
    opts = Keyword.put(opts, :timeout, timeout)

    with {:ok, conn} <- HTTP1.connect(scheme, host, port, mode: :passive, transport_opts: opts) do
      # Let the pool close the socket if the caller dies before checkin.
      NimblePool.update(from, conn)
      HTTP1.controlling_process(conn, owner)
    end
  catch
    :exit, :badarg -> {:error, ArgumentError.exception("invalid connection options")}
  end

  # Mint sets send_timeout when connecting, but the next caller can have a
  # shorter deadline. Apply the remaining budget on every checkout.
  defp set_send_timeout(conn, config, deadline) do
    {scheme, _, _} = config.endpoint
    transport = if scheme == :https, do: :ssl, else: :inet

    timeout =
      min(HTTP.to_timeout(deadline), Keyword.get(config.transport_opts, :send_timeout, :infinity))

    case transport.setopts(HTTP1.get_socket(conn), send_timeout: timeout) do
      :ok -> :ok
      {:error, reason} -> {:error, Mint.TransportError.exception(reason: reason)}
    end
  end

  defp check_server(conn, headers) do
    actual = :proplists.get_value("x-clickhouse-server-display-name", headers, nil)

    case HTTP1.get_private(conn, :server_display_name) do
      nil ->
        HTTP1.put_private(conn, :server_display_name, actual)

      expected ->
        if actual && actual != expected do
          Logger.warning(
            "Server mismatch detected. Expected #{inspect(expected)} but got #{inspect(actual)}!"
          )
        end

        conn
    end
  end

  @impl NimblePool
  def init_worker(config), do: {:ok, nil, config}

  @impl NimblePool
  def handle_checkout(:request, _from, conn, config), do: {:ok, {conn, config}, conn, config}

  @impl NimblePool
  def handle_update(conn, _previous, config), do: {:ok, conn, config}

  @impl NimblePool
  def handle_checkin(:discard, _from, _previous, config), do: {:remove, :discard, config}

  def handle_checkin(conn, _from, _previous, config) do
    if HTTP1.open?(conn), do: {:ok, conn, config}, else: {:remove, :closed, config}
  end

  @impl NimblePool
  def handle_ping(_conn, _config), do: {:remove, :idle}

  @impl NimblePool
  def terminate_worker(_reason, conn, config) do
    if conn, do: HTTP1.close(conn)
    {:ok, config}
  end
end
