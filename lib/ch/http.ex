defmodule Ch.HTTP do
  @moduledoc """
  ClickHouse HTTP helpers that work without a pool.

  Use `encode_request/3` and `decode_response/4` with any HTTP client.
  On an active Mint connection, use `request/2` and `stream/2` for raw events.
  For a passive Mint HTTP/1 connection, `request/3` sends the encoded
  request and returns the updated connection and complete HTTP response.
  The caller owns the connection and decides when to close it.
  """
  alias Mint.HTTP1

  import Kernel, except: [to_timeout: 1]

  @typedoc """
  Represents a deadline for an operation.

  Either `:infinity` or `{:deadline, timestamp}` where `timestamp` is an absolute
  time in milliseconds from `System.monotonic_time(:millisecond)`.
  """
  @type deadline :: {:deadline, integer} | :infinity

  @doc """
  Converts a relative timeout (milliseconds) to a `t:deadline/0`.

  ### Examples

      iex> {:deadline, deadline} = Ch.HTTP.to_deadline(1_000)
      iex> is_integer(deadline)
      true

      iex> (Ch.HTTP.to_deadline(1_000) |> Ch.HTTP.to_timeout()) in 0..1_000
      true

      iex> Ch.HTTP.to_deadline(:infinity)
      :infinity

      iex> Ch.HTTP.to_deadline({:deadline, 123})
      {:deadline, 123}

  """
  @spec to_deadline(timeout | deadline) :: deadline
  def to_deadline(:infinity = inf), do: inf
  def to_deadline({:deadline, _timestamp} = deadline), do: deadline

  def to_deadline(timeout) when is_integer(timeout) do
    {:deadline, System.monotonic_time(:millisecond) + timeout}
  end

  @doc """
  Returns the remaining milliseconds until a `t:deadline/0`.

  ### Examples

      iex> Ch.HTTP.to_timeout({:deadline, System.monotonic_time(:millisecond) + 1_000}) in 0..1_000
      true

      iex> {:deadline, deadline} = Ch.HTTP.to_timeout({:deadline, System.monotonic_time(:millisecond) + 1_000}) |> Ch.HTTP.to_deadline()
      iex> is_integer(deadline)
      true

      iex> Ch.HTTP.to_timeout(:infinity)
      :infinity

      iex> Ch.HTTP.to_timeout(123)
      123

  """
  @spec to_timeout(timeout | deadline) :: timeout
  def to_timeout(:infinity = inf), do: inf
  def to_timeout(timeout) when is_integer(timeout), do: timeout

  def to_timeout({:deadline, timestamp}) do
    max(0, timestamp - System.monotonic_time(:millisecond))
  end

  @doc """
  Builds the request path for a ClickHouse HTTP request.

  ### Examples

      iex> Ch.HTTP.path(%{})
      "/"

      iex> Ch.HTTP.path(%{"city" => "Prague"})
      "/?param_city=Prague"

      iex> Ch.HTTP.path(%{}, output_format_binary_write_json_as_string: true)
      "/?output_format_binary_write_json_as_string=true"

      iex> Ch.HTTP.path(%{"city" => "Prague"}, %{"query_id" => "550e8400"})
      "/?param_city=Prague&query_id=550e8400"

  """
  @spec path(Ch.query_params(), Enumerable.t()) :: String.t()
  def path(params, options \\ []) when is_map(params) do
    params = params |> encode_params() |> URI.encode_query()
    options = URI.encode_query(options)

    case {params, options} do
      {"", ""} -> "/"
      {"", options} -> "/?" <> options
      {params, ""} -> "/?" <> params
      {params, options} -> "/?" <> params <> "&" <> options
    end
  end

  # Encodes query parameters for ClickHouse HTTP URL binding.
  #
  # ClickHouse uses an "escaped" parameter format identical to its TSV format escaping
  # (see https://clickhouse.com/docs/en/interfaces/http#tabs-in-url-parameters):
  # tab (\t), newline (\n), and backslash (\) are backslash-escaped.
  defp encode_params(params) do
    Enum.map(params, fn {k, v} -> {"param_#{k}", encode_param(v)} end)
  end

  defp encode_param(n) when is_integer(n), do: Integer.to_string(n)
  defp encode_param(f) when is_float(f), do: Float.to_string(f)

  defp encode_param(b) when is_binary(b) do
    escape_param([{"\\", "\\\\"}, {"\t", "\\\t"}, {"\n", "\\\n"}], b)
  end

  defp encode_param(b) when is_boolean(b), do: Atom.to_string(b)
  defp encode_param(nil), do: "\\N"
  defp encode_param(%Decimal{} = d), do: decimal_to_string!(d)
  defp encode_param(%Date{} = date), do: Date.to_iso8601(date)
  defp encode_param(%NaiveDateTime{} = naive), do: NaiveDateTime.to_iso8601(naive)
  defp encode_param(%Time{} = time), do: Time.to_iso8601(time)

  defp encode_param(%DateTime{microsecond: {_value, precision}} = dt) when precision > 0 do
    # Padding needed for small values, as below: without it, 1000 to 9999 seconds since the epoch
    # ("1600.000000") are read as a year and fail to parse.
    unix = DateTime.to_unix(dt, Integer.pow(10, precision))

    unsigned =
      1
      |> Decimal.new(abs(unix), -precision)
      |> Decimal.to_string(:normal)
      |> String.pad_leading(5 + 1 + precision, "0")

    if unix < 0, do: "-" <> unsigned, else: unsigned
  end

  defp encode_param(%DateTime{} = dt) do
    # Padding needed for small values: https://github.com/ClickHouse/ClickHouse/issues/64708
    dt = DateTime.to_unix(dt, :second)
    unsigned = dt |> abs() |> Integer.to_string() |> String.pad_leading(5, "0")
    if dt < 0, do: "-" <> unsigned, else: unsigned
  end

  defp encode_param(tuple) when is_tuple(tuple) do
    IO.iodata_to_binary([?(, encode_array_params(Tuple.to_list(tuple)), ?)])
  end

  defp encode_param(a) when is_list(a) do
    IO.iodata_to_binary([?[, encode_array_params(a), ?]])
  end

  defp encode_param(m) when is_map(m) do
    IO.iodata_to_binary([?{, encode_map_params(Map.to_list(m)), ?}])
  end

  defp encode_array_params([last]), do: encode_array_param(last)

  defp encode_array_params([s | rest]) do
    [encode_array_param(s), ?, | encode_array_params(rest)]
  end

  defp encode_array_params([] = empty), do: empty

  defp encode_map_params([last]), do: encode_map_param(last)

  defp encode_map_params([kv | rest]) do
    [encode_map_param(kv), ?, | encode_map_params(rest)]
  end

  defp encode_map_params([] = empty), do: empty

  defp encode_array_param(s) when is_binary(s) do
    [?', escape_param([{"'", "''"}, {"\\", "\\\\"}], s), ?']
  end

  defp encode_array_param(nil), do: "null"

  defp encode_array_param(%s{} = param) when s in [Date, NaiveDateTime, DateTime] do
    [?', encode_param(param), ?']
  end

  defp encode_array_param(v), do: encode_param(v)

  defp encode_map_param({k, v}) do
    [encode_array_param(k), ?:, encode_array_param(v)]
  end

  defp escape_param([{pattern, replacement} | escapes], param) do
    param = String.replace(param, pattern, replacement)
    escape_param(escapes, param)
  end

  defp escape_param([], param), do: param

  @compile inline: [decimal_to_string!: 1]
  defp decimal_to_string!(%Decimal{coef: coef}) when coef in [:NaN, :inf] do
    raise ArgumentError, "ClickHouse Decimal values must be finite"
  end

  defp decimal_to_string!(d), do: Decimal.to_string(d, :scientific)

  @user_agent "ch/" <> Mix.Project.config()[:version]

  @type request :: {String.t(), String.t(), Mint.Types.headers(), iodata()}

  @doc """
  Builds the method, path, headers and body for a ClickHouse request.

  The body is passed through as iodata. Parameters and settings go in the
  URL. Explicit headers override the database, authentication and format
  options. The result can contain credentials.

      iex> {method, path, headers, body} = Ch.HTTP.encode_request("SELECT {n:UInt8}", %{"n" => 1})
      iex> {method, path, body}
      {"POST", "/?param_n=1", "SELECT {n:UInt8}"}
      iex> {"x-clickhouse-format", "RowBinaryWithNamesAndTypes"} in headers
      true
  """
  @spec encode_request(iodata(), Ch.query_params(), [Ch.query_option()]) :: request()
  def encode_request(body, params \\ %{}, opts \\ []) do
    encode_request(body, params, opts, [])
  end

  @doc false
  def encode_request(body, params, opts, defaults)
      when is_map(params) and (is_binary(body) or is_list(body)) do
    settings = Map.merge(settings(defaults), settings(opts))
    headers = Enum.map(Keyword.get(opts, :headers, []), fn {k, v} -> {String.downcase(k), v} end)

    headers =
      headers
      |> put_new("user-agent", @user_agent)
      |> put_new("x-clickhouse-format", opts[:format] || "RowBinaryWithNamesAndTypes")
      |> put_new("x-clickhouse-database", opts[:database] || defaults[:database])
      |> put_new("x-clickhouse-user", opts[:username] || defaults[:username])
      |> put_new("x-clickhouse-key", opts[:password] || defaults[:password])

    {"POST", path(params, settings), headers, body}
  end

  defp settings(opts),
    do: Map.new(Keyword.get(opts, :settings, []), fn {k, v} -> {to_string(k), v} end)

  defp put_new(headers, _key, nil), do: headers

  defp put_new(headers, key, value) do
    if List.keymember?(headers, key, 0), do: headers, else: [{key, value} | headers]
  end

  @doc """
  Decodes a complete ClickHouse HTTP response, including any trailers.

  Self-describing RowBinary results are decoded by default. Pass `decode: false`
  to keep the original response bytes. HTTP errors retain status and headers.

      iex> {:ok, result} = Ch.HTTP.decode_response(200, [{"X-ClickHouse-Format", "CSV"}], "1\\n")
      iex> result.data
      "1\\n"
  """
  @spec decode_response(Mint.Types.status(), Mint.Types.headers(), iodata(), [Ch.query_option()]) ::
          {:ok, Ch.Result.t()} | {:error, Ch.Error.t()}
  def decode_response(status, headers, data, opts \\ []) do
    headers = Enum.map(headers, fn {name, value} -> {String.downcase(name, :ascii), value} end)
    Ch.Result.decode(status, headers, data, Keyword.get(opts, :decode, true))
  end

  @doc """
  Sends a complete encoded request and returns immediately with a request reference.

  On an active Mint connection, pass incoming messages to `stream/2` and
  use the reference to identify this request's events. Keep the updated
  connection returned by each call. For a buffered response on a passive
  HTTP/1 connection, use `request/3`.
  """
  @spec request(Mint.HTTP.t(), request()) ::
          {:ok, Mint.HTTP.t(), Mint.Types.request_ref()}
          | {:error, Mint.HTTP.t(), Mint.Types.error()}
  def request(conn, {method, path, headers, body}) when is_binary(body) or is_list(body) do
    Mint.HTTP.request(conn, method, path, headers, body)
  end

  @doc """
  Processes one socket message on an active Mint connection.

  Returns the same events as `Mint.HTTP.stream/2`, including request references
  and any events received before a transport error. Unrelated messages return
  `:unknown`. A single message can produce zero or more events.

  Consume `{:data, ref, bytes}` as they arrive or collect the final status,
  headers, trailers and body for each reference. Call `decode_response/4`
  only after `{:done, ref}`. This function never buffers a complete response
  or receives messages on the caller's behalf.
  """
  @spec stream(Mint.HTTP.t(), term()) ::
          {:ok, Mint.HTTP.t(), [Mint.Types.response()]}
          | {:error, Mint.HTTP.t(), Mint.Types.error(), [Mint.Types.response()]}
          | :unknown
  defdelegate stream(conn, message), to: Mint.HTTP

  @doc """
  Sends one encoded request over an idle, passive `Mint.HTTP1` connection.

  Returns the HTTP status, headers and body even for error responses.
  Use `decode_response/4` to interpret them. Always use the returned connection
  for subsequent requests. Close it after a transport error or timeout.

  The timeout bounds response reads. Configure the socket's send timeout
  when connecting. This function never retries or checks out a pool worker.
  """
  @spec request(HTTP1.t(), request(), timeout() | deadline()) ::
          {:ok, HTTP1.t(), Mint.Types.status(), Mint.Types.headers(), iodata()}
          | {:error, HTTP1.t(), Mint.Types.error()}
  def request(conn, encoded_request, timeout) do
    deadline = to_deadline(timeout)

    cond do
      HTTP1.open_request_count(conn) != 0 ->
        raise ArgumentError, "expected a Mint connection with no outstanding requests"

      to_timeout(deadline) == 0 ->
        {:error, conn, Mint.TransportError.exception(reason: :timeout)}

      true ->
        with {:ok, conn, _ref} <- request(conn, encoded_request) do
          recv(conn, deadline, [], nil, [], [])
        end
    end
  end

  # A new status starts a new response after an informational response such as 100 Continue.
  defp recv(conn, deadline, [{:status, _, status} | rest], _, _, _) do
    recv(conn, deadline, rest, status, [], [])
  end

  defp recv(conn, deadline, [{:headers, _, more} | rest], status, headers, data) do
    recv(conn, deadline, rest, status, headers ++ more, data)
  end

  defp recv(conn, deadline, [{:data, _, chunk} | rest], status, headers, data) do
    recv(conn, deadline, rest, status, headers, [chunk | data])
  end

  defp recv(conn, _deadline, [{:done, _}], status, headers, data) do
    {:ok, conn, status, headers, Enum.reverse(data)}
  end

  defp recv(conn, _deadline, [{:error, _, error} | _], _, _, _) do
    {:error, conn, error}
  end

  defp recv(conn, deadline, [], status, headers, data) do
    case to_timeout(deadline) do
      0 ->
        {:error, conn, Mint.TransportError.exception(reason: :timeout)}

      timeout ->
        case HTTP1.recv(conn, 0, timeout) do
          {:ok, conn, responses} -> recv(conn, deadline, responses, status, headers, data)
          {:error, conn, error, _} -> {:error, conn, error}
        end
    end
  end
end
