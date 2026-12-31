defmodule Ch.HTTP do
  @moduledoc """
  ClickHouse HTTP helpers that work without a pool.

  Use `encode_request/3` and `decode_response/4` with any HTTP client.
  Wrap an active Mint connection with `new/1`, then use `request/2` and
  `stream/2` to decode rows as they arrive.
  For a passive Mint HTTP/1 connection, `request/3` sends the encoded
  request and returns the updated connection and complete HTTP response.
  The caller owns the connection and decides when to close it.
  """
  alias Ch.{Result, RowBinary}
  alias Mint.HTTP1

  import Kernel, except: [to_timeout: 1]

  @enforce_keys [:conn]
  defstruct [:conn, responses: %{}]

  @typedoc """
  A caller-owned client for an active Mint connection.

  Use `client.conn` with `Mint.HTTP.is_connection_message/2`. The client
  tracks each request in `responses`.
  """
  @type t :: %__MODULE__{conn: Mint.HTTP.t(), responses: %{Mint.Types.request_ref() => term()}}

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

  @type params :: %{optional(String.t() | atom()) => term()}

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
  @spec path(params(), Enumerable.t()) :: String.t()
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

  @doc false
  def encode_param(n) when is_integer(n), do: Integer.to_string(n)
  def encode_param(f) when is_float(f), do: Float.to_string(f)

  def encode_param(b) when is_binary(b) do
    escape_param([{"\\", "\\\\"}, {"\t", "\\\t"}, {"\n", "\\\n"}], b)
  end

  def encode_param(b) when is_boolean(b), do: Atom.to_string(b)
  def encode_param(nil), do: "\\N"
  def encode_param(%Decimal{} = d), do: decimal_to_string!(d)
  def encode_param(%Date{} = date), do: Date.to_iso8601(date)
  def encode_param(%NaiveDateTime{} = naive), do: NaiveDateTime.to_iso8601(naive)
  def encode_param(%Time{} = time), do: Time.to_iso8601(time)

  def encode_param(%DateTime{microsecond: {_value, precision}} = dt) when precision > 0 do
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

  def encode_param(%DateTime{} = dt) do
    # Padding needed for small values: https://github.com/ClickHouse/ClickHouse/issues/64708
    dt = DateTime.to_unix(dt, :second)
    unsigned = dt |> abs() |> Integer.to_string() |> String.pad_leading(5, "0")
    if dt < 0, do: "-" <> unsigned, else: unsigned
  end

  def encode_param(tuple) when is_tuple(tuple) do
    IO.iodata_to_binary([?(, encode_array_params(Tuple.to_list(tuple)), ?)])
  end

  def encode_param(a) when is_list(a) do
    IO.iodata_to_binary([?[, encode_array_params(a), ?]])
  end

  def encode_param(m) when is_map(m) do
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

  @type request_option ::
          {:database, String.t()}
          | {:username, String.t()}
          | {:password, String.t()}
          | {:format, String.t()}
          | {:headers, Mint.Types.headers()}
          | {:settings, Keyword.t() | map()}

  @doc """
  Builds the method, path, headers and body for a ClickHouse request.

  Supply the complete body as iodata, including any encoded rows. Named
  parameters and `:settings` go in the URL. By default the response format
  is `RowBinaryWithNamesAndTypes`. Explicit `:headers` override `:database`,
  `:username`, `:password` and `:format`. The result can contain credentials.

      iex> {method, path, headers, body} = Ch.HTTP.encode_request("SELECT {n:UInt8}", %{"n" => 1})
      iex> {method, path, body}
      {"POST", "/?param_n=1", "SELECT {n:UInt8}"}
      iex> {"x-clickhouse-format", "RowBinaryWithNamesAndTypes"} in headers
      true
  """
  @spec encode_request(iodata(), params(), [request_option()]) :: request()
  def encode_request(body, params \\ %{}, opts \\ [])
      when is_map(params) and (is_binary(body) or is_list(body)) do
    settings = Keyword.get(opts, :settings, [])
    headers = Enum.map(Keyword.get(opts, :headers, []), fn {k, v} -> {String.downcase(k), v} end)

    headers =
      headers
      |> put_new("user-agent", @user_agent)
      |> put_new("x-clickhouse-format", opts[:format] || "RowBinaryWithNamesAndTypes")
      |> put_new("x-clickhouse-database", opts[:database])
      |> put_new("x-clickhouse-user", opts[:username])
      |> put_new("x-clickhouse-key", opts[:password])

    {"POST", path(params, settings), headers, body}
  end

  defp put_new(headers, _key, nil), do: headers

  defp put_new(headers, key, value) do
    if List.keymember?(headers, key, 0), do: headers, else: [{key, value} | headers]
  end

  @doc """
  Decodes a complete ClickHouse HTTP response, including any trailers.

  Self-describing RowBinary results are decoded by default. Pass `decode: false`
  to keep the original response bytes in `result.data`. The decoder leaves
  `result.command` unset. HTTP errors retain status and headers.

      iex> {:ok, result} = Ch.HTTP.decode_response(200, [{"X-ClickHouse-Format", "CSV"}], "1\\n")
      iex> result.data
      "1\\n"
  """
  @spec decode_response(Mint.Types.status(), Mint.Types.headers(), iodata(), decode: boolean()) ::
          {:ok, Ch.Result.t()} | {:error, Ch.Error.t()}
  def decode_response(status, headers, data, opts \\ []) do
    headers = Enum.map(headers, fn {name, value} -> {String.downcase(name, :ascii), value} end)
    decode? = Keyword.get(opts, :decode, true)

    cond do
      status != 200 ->
        {:error, response_error(status, headers, data)}

      decode? and header(headers, "x-clickhouse-format") == "RowBinaryWithNamesAndTypes" ->
        case decompress(data, headers) do
          "" ->
            raw_result(headers, data)

          bytes ->
            [columns, types | rows] = RowBinary.decode_names_and_types_and_rows(bytes)

            {:ok,
             %Result{
               columns: columns,
               types: types,
               rows: rows,
               num_rows: length(rows),
               headers: headers
             }}
        end

      true ->
        raw_result(headers, data)
    end
  end

  defp response_error(status, headers, data) do
    Ch.Error.new(status, headers, decompress(data, headers))
  end

  defp raw_result(headers, data) do
    {:ok, %Result{headers: headers, data: data, num_rows: written_rows(headers)}}
  end

  defp written_rows(headers) do
    with summary when is_binary(summary) <- header(headers, "x-clickhouse-summary"),
         {:ok, %{"written_rows" => count}} when is_binary(count) <- Jason.decode(summary),
         {n, ""} when n > 0 <- Integer.parse(count) do
      n
    else
      _ -> nil
    end
  end

  defp header(headers, name), do: :proplists.get_value(name, headers, nil)

  defp decompress(data, headers) do
    encoding = header(headers, "content-encoding")

    cond do
      encoding in [nil, "identity"] -> IO.iodata_to_binary(data)
      IO.iodata_length(data) == 0 -> ""
      encoding == "gzip" -> :zlib.gunzip(data)
      encoding == "zstd" -> decompress_zstd(data)
      true -> raise ArgumentError, "unsupported content encoding: #{inspect(encoding)}"
    end
  end

  if Code.ensure_loaded?(:zstd) do
    defp decompress_zstd(data), do: IO.iodata_to_binary(:zstd.decompress(data))
  else
    defp decompress_zstd(_data),
      do: raise(ArgumentError, "Zstd decoding requires OTP 28 or later")
  end

  @typedoc """
  A Mint response event, decoded column metadata or a batch of complete rows.
  """
  @type event ::
          Mint.Types.response()
          | {:columns, Mint.Types.request_ref(), [String.t()], [String.t()]}
          | {:rows, Mint.Types.request_ref(), [[term()]]}

  @doc """
  Wraps an active Mint connection in a client owned by the calling process.

  For HTTP/1, keep Mint's default `stream_headers: false` so each response
  arrives with a complete set of headers.

  Keep the client returned by each call to `request/2` and `stream/2`.
  It holds the latest connection and any unfinished headers and rows.
  Call `close/1` when you are done.
  """
  @spec new(Mint.HTTP.t()) :: t()
  def new(conn), do: %__MODULE__{conn: conn}

  @doc """
  Sends a complete request and returns the updated client and a request reference.

  Pass socket messages to `stream/2` and match events by reference. Each
  request has its own decoder. For raw bytes, use `request(client, request, decode: false)`.
  """
  @spec request(t(), request()) ::
          {:ok, t(), Mint.Types.request_ref()} | {:error, t(), Mint.Types.error()}
  def request(%__MODULE__{} = client, request), do: request(client, request, [])

  @doc """
  Sends a request on a caller-owned connection.

  With a client from `new/1` and keyword options, returns a reference as in
  `request/2`. Set `decode: false` to receive raw data events for successful
  responses. Keep the returned client even if the request fails.

  With an idle, passive Mint HTTP/1 connection and a timeout or deadline,
  waits for a complete HTTP response. Use `decode_response/4` to interpret
  the result. The timeout bounds response reads. Set the send timeout when
  connecting. Close the connection after a transport error or timeout.

  Ch never retries a request.
  """
  @spec request(t(), request(), decode: boolean()) ::
          {:ok, t(), Mint.Types.request_ref()} | {:error, t(), Mint.Types.error()}
  @spec request(HTTP1.t(), request(), timeout() | deadline()) ::
          {:ok, HTTP1.t(), Mint.Types.status(), Mint.Types.headers(), iodata()}
          | {:error, HTTP1.t(), Mint.Types.error()}
  def request(%__MODULE__{} = client, {method, path, headers, body}, opts)
      when is_list(opts) and (is_binary(body) or is_list(body)) do
    decode? = Keyword.get(opts, :decode, true)

    case Mint.HTTP.request(client.conn, method, path, headers, body) do
      {:ok, conn, ref} ->
        responses = Map.put(client.responses, ref, {:waiting, decode?})
        {:ok, %{client | conn: conn, responses: responses}, ref}

      {:error, conn, reason} ->
        {:error, after_error(conn, client.responses), reason}
    end
  end

  def request(conn, {method, path, headers, body}, timeout)
      when is_integer(timeout) or timeout == :infinity or is_tuple(timeout) do
    deadline = to_deadline(timeout)

    cond do
      HTTP1.open_request_count(conn) != 0 ->
        raise ArgumentError, "expected a Mint connection with no outstanding requests"

      to_timeout(deadline) == 0 ->
        {:error, conn, Mint.TransportError.exception(reason: :timeout)}

      true ->
        with {:ok, conn, _ref} <- HTTP1.request(conn, method, path, headers, body) do
          recv(conn, deadline, [], nil, [], [])
        end
    end
  end

  @doc """
  Parses a socket message and returns events tagged with the request reference.

  For a successful `RowBinaryWithNamesAndTypes` response, expect one
  `{:columns, ref, names, types}` event and a `{:rows, ref, rows}` event
  whenever complete rows are available. A single message may contain both
  metadata and rows. Only incomplete data carries over to the next call.
  Other formats and requests sent with `decode: false` emit raw `:data` events.

  Keep the returned client even when no events were emitted. Mint status,
  headers and trailers pass through. Each request ends with `{:done, ref}` or
  `{:error, ref, exception}`. A later error can follow earlier rows. On a
  transport failure, process any returned events before handling the failure.
  Unrelated messages return `:unknown`.
  """
  @spec stream(t(), term()) ::
          {:ok, t(), [event()]}
          | {:error, t(), Mint.Types.error(), [event()]}
          | :unknown
  def stream(%__MODULE__{} = client, message) do
    case Mint.HTTP.stream(client.conn, message) do
      {:ok, conn, events} ->
        {events, responses} = Enum.flat_map_reduce(events, client.responses, &handle_event/2)
        {:ok, %{client | conn: conn, responses: responses}, events}

      {:error, conn, reason, events} ->
        {events, responses} = Enum.flat_map_reduce(events, client.responses, &handle_event/2)
        {:error, after_error(conn, responses), reason, events}

      :unknown ->
        :unknown
    end
  end

  # A rejected request can leave other responses in flight.
  defp after_error(conn, responses) do
    responses = if Mint.HTTP.open?(conn, :read), do: responses, else: close_responses(responses)
    %__MODULE__{conn: conn, responses: responses}
  end

  @doc """
  Closes the Mint connection and releases all pending response decoders.
  """
  @spec close(t()) :: {:ok, t()}
  def close(%__MODULE__{} = client) do
    {:ok, conn} = Mint.HTTP.close(client.conn)
    {:ok, %{client | conn: conn, responses: close_responses(client.responses)}}
  end

  defp close_responses(responses) do
    Enum.each(responses, fn {_, state} -> close_decoder(state) end)
    %{}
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

  # Pass through Mint events for requests started outside Ch.HTTP.
  defp handle_event(event, responses) do
    ref = elem(event, 1)

    case responses do
      %{^ref => state} ->
        case advance(state, event, ref) do
          {events, :done} ->
            close_decoder(state)
            {events, Map.delete(responses, ref)}

          {events, next} ->
            {events, Map.put(responses, ref, next)}
        end

      _ ->
        {[event], responses}
    end
  end

  defp advance(state, event, ref) do
    decode_event(state, event)
  rescue
    error ->
      # The HTTP response can still have bytes in flight. Drain them without
      # producing a second terminal event for this request.
      if elem(event, 0) == :done do
        {[{:error, ref, error}], :done}
      else
        close_decoder(state)
        {[{:error, ref, error}], :discard}
      end
  end

  defp decode_event(:discard, event) when elem(event, 0) in [:done, :error], do: {[], :done}
  defp decode_event(:discard, _event), do: {[], :discard}
  defp decode_event(_state, {:error, _, _} = event), do: {[event], :done}

  # Informational responses pass through until the final status arrives.
  defp decode_event({:waiting, decode?}, {:status, _, status} = event) when status >= 200 do
    {[event], {:status, status, decode?}}
  end

  defp decode_event({:status, 200, decode?}, {:headers, _, headers} = event) do
    if decode? and header(headers, "x-clickhouse-format") == "RowBinaryWithNamesAndTypes" do
      decoder = open_decoder(header(headers, "content-encoding"))
      {[event], {:binary, decoder, :empty}}
    else
      # Raw response events no longer need a decoder.
      {[event], :done}
    end
  end

  defp decode_event({:status, status, _}, {:headers, _, headers} = event) do
    {[event], {:error_body, status, headers, []}}
  end

  defp decode_event({:error_body, status, headers, chunks}, {:headers, _, trailers} = event) do
    {[event], {:error_body, status, headers ++ trailers, chunks}}
  end

  defp decode_event({:error_body, status, headers, chunks}, {:data, _, data}) do
    {[], {:error_body, status, headers, [data | chunks]}}
  end

  defp decode_event({:error_body, status, headers, chunks}, {:done, ref}) do
    error = response_error(status, headers, Enum.reverse(chunks))
    {[{:error, ref, error}], :done}
  end

  defp decode_event({:binary, decoder, state}, {:data, ref, data}) do
    bytes = decompress_chunk(decoder, data)
    state = if state == :empty, do: {:header, "", nil}, else: state
    {events, state} = decode_chunk(state, ref, bytes)
    {events, {:binary, decoder, state}}
  end

  # A successful INSERT or DDL response can be empty even when the
  # server includes format and content-encoding headers.
  defp decode_event({:binary, _, :empty}, {:done, _} = done), do: {[done], :done}

  defp decode_event({:binary, decoder, state}, {:done, ref} = done) do
    bytes = finish_decoder(decoder)
    {events, state} = decode_chunk(state, ref, bytes)

    terminal =
      case state do
        {:header, "", nil} ->
          done

        {:header, _, _} ->
          {:error, ref, ArgumentError.exception("incomplete RowBinaryWithNamesAndTypes header")}

        {:rows, _, "", nil} ->
          done

        {:rows, _, _, _} ->
          {:error, ref, ArgumentError.exception("incomplete RowBinary row")}
      end

    {events ++ [terminal], :done}
  end

  defp decode_event(_, {:done, _} = event), do: {[event], :done}
  defp decode_event(state, event), do: {[event], state}

  defp decode_chunk(state, _, ""), do: {[], state}

  defp decode_chunk({:header, buffer, continuation}, ref, data) do
    case RowBinary.decode_header_continue(buffer <> data, continuation) do
      {:more, rest, continuation} ->
        {[], {:header, rest, continuation}}

      {:ok, names, types, rest} ->
        schema = RowBinary.decoding_types(types)

        schema = if Enum.all?(schema, &zero_width?/1), do: :zero_width, else: schema

        {events, state} = decode_chunk({:rows, schema, "", nil}, ref, rest)
        {[{:columns, ref, names, types} | events], state}
    end
  end

  defp decode_chunk({:rows, :zero_width, _, _}, _, _) do
    raise ArgumentError, "RowBinary schema consumes no bytes"
  end

  defp decode_chunk({:rows, types, buffer, continuation}, ref, data) do
    {rows, rest, continuation} =
      RowBinary.decode_rows_continue(buffer <> data, types, continuation)

    events = if rows == [], do: [], else: [{:rows, ref, rows}]
    {events, {:rows, types, rest, continuation}}
  end

  defp zero_width?(:nothing), do: true
  defp zero_width?({:fixed_string, 0}), do: true
  defp zero_width?({:tuple, types}), do: Enum.all?(types, &zero_width?/1)
  defp zero_width?(_), do: false

  defp open_decoder(encoding) when encoding in [nil, "identity"], do: nil

  defp open_decoder("gzip") do
    z = :zlib.open()
    :ok = :zlib.inflateInit(z, 31, :reset)
    {:gzip, z}
  end

  if Code.ensure_loaded?(:zstd) do
    defp open_decoder("zstd") do
      {:ok, ctx} = :zstd.context(:decompress)
      {:zstd, ctx}
    end
  else
    defp open_decoder("zstd"), do: raise(ArgumentError, "Zstd decoding requires OTP 28 or later")
  end

  defp open_decoder(other),
    do: raise(ArgumentError, "unsupported content encoding: #{inspect(other)}")

  defp decompress_chunk(nil, chunk), do: chunk
  defp decompress_chunk({:gzip, z}, chunk), do: IO.iodata_to_binary(:zlib.inflate(z, chunk))

  if Code.ensure_loaded?(:zstd) do
    defp decompress_chunk({:zstd, ctx}, chunk), do: IO.iodata_to_binary(inflate_zstd(ctx, chunk))

    defp inflate_zstd(ctx, chunk) do
      case :zstd.stream(ctx, chunk) do
        {:continue, output} -> output
        {:continue, rest, output} -> [output, inflate_zstd(ctx, rest)]
      end
    end
  end

  defp finish_decoder(nil), do: ""

  defp finish_decoder({:gzip, z}) do
    :ok = :zlib.inflateEnd(z)
    ""
  end

  if Code.ensure_loaded?(:zstd) do
    # OTP may accept a truncated frame. The row decoder must still check for incomplete rows.
    defp finish_decoder({:zstd, ctx}) do
      {:done, output} = :zstd.finish(ctx, "")
      IO.iodata_to_binary(output)
    end
  end

  defp close_decoder({:binary, {:gzip, z}, _}), do: :zlib.close(z)

  if Code.ensure_loaded?(:zstd) do
    defp close_decoder({:binary, {:zstd, ctx}, _}), do: :zstd.close(ctx)
  end

  defp close_decoder(_), do: :ok
end
