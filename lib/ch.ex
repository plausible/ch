defmodule Ch do
  @moduledoc "Minimal HTTP ClickHouse client."
  alias Ch.{Connection, Result}

  # Kernel.to_timeout/1 was added in Elixir 1.17.
  if function_exported?(Kernel, :to_timeout, 1) do
    @idle_timeout Kernel.to_timeout(second: 5)
    @query_timeout Kernel.to_timeout(second: 30)
  else
    @idle_timeout :timer.seconds(5)
    @query_timeout :timer.seconds(30)
  end

  @common_options [
    database: [
      type: :string,
      type_spec: quote(do: String.t()),
      type_doc: "`t:String.t/0`",
      doc:
        "ClickHouse database. Queries inherit the connection database, which defaults to the server default."
    ],
    username: [
      type: :string,
      type_spec: quote(do: String.t()),
      type_doc: "`t:String.t/0`",
      doc: "ClickHouse username."
    ],
    password: [
      type: :string,
      type_spec: quote(do: String.t()),
      type_doc: "`t:String.t/0`",
      redact: true,
      doc: "ClickHouse user password."
    ],
    settings: [
      type: {:custom, __MODULE__, :validate_settings, []},
      type_spec: quote(do: map() | [{String.t() | atom(), term()}]),
      type_doc: "map or list of pairs",
      doc: "ClickHouse settings. Query settings override connection defaults."
    ]
  ]

  start_options = [
    url: [
      type: {:custom, __MODULE__, :validate_url, []},
      default: "http://localhost:8123",
      type_spec: quote(do: String.t()),
      redact: true,
      doc: "HTTP or HTTPS endpoint. Explicit scheme, hostname and port take precedence."
    ],
    pool_size: [type: :pos_integer, default: 20, doc: "Maximum open connections."],
    name: [
      type: {:custom, __MODULE__, :validate_name, []},
      type_spec: quote(do: GenServer.name()),
      doc: "Registered pool name."
    ],
    worker_idle_timeout: [
      type: :timeout,
      default: @idle_timeout,
      doc: "Idle connection expiry in milliseconds. Use :infinity to disable expiry."
    ],
    configure: [
      type: {:fun, 1},
      doc: "Function that transforms startup options before the pool starts."
    ],
    scheme: [
      type: {:in, ["http", "https"]},
      type_spec: quote(do: String.t()),
      type_doc: "`t:String.t/0`",
      doc: ~s(HTTP scheme, either `"http"` or `"https"`. Defaults to `"http"`.)
    ],
    hostname: [
      type: :string,
      type_spec: quote(do: String.t()),
      type_doc: "`t:String.t/0`",
      doc: ~s(Server hostname. Defaults to `"localhost"`.)
    ],
    port: [
      type: {:in, 1..65535},
      type_spec: quote(do: :inet.port_number()),
      type_doc: "`t::inet.port_number/0`",
      doc: "HTTP port. Defaults to `8123`."
    ],
    transport_opts: [
      type: :keyword_list,
      default: [],
      type_spec: quote(do: [:gen_tcp.connect_option() | :ssl.tls_client_option()]),
      type_doc: "list of `t::gen_tcp.connect_option/0` or `t::ssl.tls_client_option/0`",
      doc: "Options for the underlying transport. See `Mint.HTTP1.connect/4`."
    ]
  ]

  @start_options @common_options ++ start_options
  @start_schema NimbleOptions.new!(@start_options)
  @start_option_keys Keyword.keys(@start_schema.schema)

  query_options = [
    timeout: [
      type: :timeout,
      doc:
        "Time budget in milliseconds for checkout, connection and response. Defaults to 30,000."
    ],
    headers: [
      type: {:list, {:tuple, [:string, :string]}},
      type_spec: quote(do: Mint.Types.headers()),
      type_doc: "`t:Mint.Types.headers/0`",
      redact: true,
      doc: "Custom HTTP headers for the request."
    ],
    format: [
      type: :string,
      type_spec: quote(do: String.t()),
      doc: "Custom ClickHouse response format."
    ],
    decode: [
      type: :boolean,
      doc: "Decode RowBinaryWithNamesAndTypes responses. Defaults to true."
    ]
  ]

  @query_schema NimbleOptions.new!(@common_options ++ query_options)
  @query_option_keys Keyword.keys(@query_schema.schema)

  @type start_option :: unquote(NimbleOptions.option_typespec(@start_schema))
  @type query_option :: unquote(NimbleOptions.option_typespec(@query_schema))
  @type query_params :: %{optional(String.t() | atom()) => term()}

  @doc """
  Starts a lazy pool of HTTP/1 connections. The first query opens a socket.
  Ch validates startup options after running the optional configuration function.
  Invalid options raise an ArgumentError.

  #{NimbleOptions.docs(@start_schema)}
  """
  @spec start_link([start_option]) :: GenServer.on_start()
  def start_link(opts \\ []) do
    opts =
      case opts[:configure] do
        configure when is_function(configure, 1) -> configure.(opts)
        _ -> opts
      end

    case validate_start_options(opts) do
      {:ok, validated} -> Connection.start_link(validated)
      {:error, error} -> raise error
    end
  end

  @doc "Returns a supervisor child specification for a pool."
  @spec child_spec([start_option]) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{id: __MODULE__, start: {__MODULE__, :start_link, [opts]}}
  end

  @doc "Stops the pool and closes its sockets."
  @spec stop(NimblePool.pool(), term(), timeout()) :: :ok
  def stop(pool, reason \\ :normal, timeout \\ :infinity),
    do: NimblePool.stop(pool, reason, timeout)

  @doc """
  Sends the complete request body as iodata and waits for the full response.

  Supply named SQL parameters as a map. For inserts, include any data directly
  in the body, for example `[sql, ?\\n, Ch.RowBinary.encode_rows(rows, types)]`.
  Ch decodes `RowBinaryWithNamesAndTypes` by default. Other formats and responses
  with decoding disabled keep their original bytes in `Ch.Result.data`.

  If the connection fails after sending starts, Ch returns the error. The server
  may already have committed the request.

  #{NimbleOptions.docs(@query_schema)}
  """
  @spec query(NimblePool.pool(), iodata(), query_params(), [query_option]) ::
          {:ok, Result.t()} | {:error, Exception.t()}
  def query(pool, body, params \\ %{}, opts \\ [])

  def query(pool, body, params, opts)
      when is_map(params) and (is_binary(body) or is_list(body)) do
    with {:ok, status, headers, data} <-
           Connection.query(pool, body, params, Keyword.put_new(opts, :timeout, @query_timeout)) do
      Ch.HTTP.decode_response(status, headers, data, opts)
    end
  end

  def query(_, _, params, _) when not is_map(params) do
    raise ArgumentError,
          "expected a map of SQL parameters. Include encoded INSERT data in the request body"
  end

  def query(_, _, _, _), do: raise(ArgumentError, "expected an iodata request body")

  @doc "Runs `query/4` and returns the result or raises the error."
  @spec query!(NimblePool.pool(), iodata(), query_params(), [query_option]) :: Result.t()
  def query!(pool, body, params \\ %{}, opts \\ []) do
    case query(pool, body, params, opts) do
      {:ok, result} -> result
      {:error, error} -> raise error
    end
  end

  @doc """
  Validates Ch startup options and fills in pool defaults.

  Returns `{:ok, validated_options}` or `{:error, %ArgumentError{}}` with a message
  describing the validation failure.

  Pass a keyword list containing only Ch startup options. To check the Ch keys
  in a list that also includes custom options, use
  `Keyword.take/2` with `start_option_keys/0`.

      iex> ch_opts = Keyword.take([hostname: "localhost", custom: 5], Ch.start_option_keys())
      [hostname: "localhost"]
      iex> {:ok, opts} = Ch.validate_start_options(ch_opts)
      iex> {opts[:hostname], opts[:pool_size]}
      {"localhost", 20}
  """
  @doc since: "0.10.0"
  @spec validate_start_options(Keyword.t()) ::
          {:ok, [start_option]} | {:error, %ArgumentError{}}
  def validate_start_options(opts) do
    validate_options(opts, @start_schema)
  end

  @doc """
  Returns the option keys accepted by `validate_start_options/1`.

      iex> Keyword.take([hostname: "localhost", custom: 5], Ch.start_option_keys())
      [hostname: "localhost"]
  """
  @doc since: "0.10.0"
  @spec start_option_keys :: [atom]
  def start_option_keys, do: @start_option_keys

  @doc """
  Validates Ch query options.

  Returns `{:ok, validated_options}` or `{:error, %ArgumentError{}}` with a message
  describing the validation failure.

  Pass a keyword list containing only Ch query options. To check the Ch keys in
  a list that also includes custom options, use `Keyword.take/2` with the
  keys returned by `query_option_keys/0`. Pass the full list when running the
  query.

      iex> ch_opts = Keyword.take([decode: false, custom: 5_000], Ch.query_option_keys())
      [decode: false]
      iex> Ch.validate_query_options(ch_opts)
      {:ok, [decode: false]}
  """
  @doc since: "0.10.0"
  @spec validate_query_options(Keyword.t()) ::
          {:ok, [query_option]} | {:error, %ArgumentError{}}
  def validate_query_options(opts) do
    validate_options(opts, @query_schema)
  end

  @doc """
  Returns the option keys accepted by `validate_query_options/1`.

      iex> Keyword.take([decode: false, custom: 5_000], Ch.query_option_keys())
      [decode: false]
  """
  @doc since: "0.10.0"
  @spec query_option_keys :: [atom]
  def query_option_keys, do: @query_option_keys

  defp validate_options(opts, schema) do
    if Keyword.keyword?(opts) do
      case NimbleOptions.validate(opts, schema) do
        {:ok, validated} -> {:ok, validated}
        {:error, error} -> {:error, ArgumentError.exception(Exception.message(error))}
      end
    else
      {:error, ArgumentError.exception("expected options to be a keyword list")}
    end
  end

  @doc false
  def validate_name(name) when is_atom(name), do: {:ok, name}
  def validate_name({:global, _} = name), do: {:ok, name}
  def validate_name({:via, module, _} = name) when is_atom(module), do: {:ok, name}
  def validate_name(_), do: {:error, "expected a registered process name"}

  @doc false
  def validate_url(value) do
    with true <- is_binary(value),
         {:ok,
          %URI{
            scheme: scheme,
            host: host,
            port: port,
            path: path,
            userinfo: nil,
            query: nil,
            fragment: nil
          }} <- URI.new(value),
         true <-
           scheme in ["http", "https"] and host not in [nil, ""] and port in 1..65535 and
             path in [nil, "/"] do
      {:ok, value}
    else
      _ ->
        {:error,
         "expected an HTTP or HTTPS endpoint without credentials, path, query or fragment"}
    end
  end

  @doc false
  def validate_settings(settings) do
    if (is_map(settings) or is_list(settings)) and
         Enum.all?(settings, fn
           {k, v} -> (is_atom(k) or is_binary(k)) and (is_binary(v) or is_number(v) or is_atom(v))
           _ -> false
         end) do
      {:ok, settings}
    else
      {:error, "expected a map or list of setting pairs"}
    end
  end

  if Code.ensure_loaded?(Ecto.ParameterizedType) do
    @behaviour Ecto.ParameterizedType

    @max_integer_string_bytes byte_size("+#{Bitwise.bsl(1, 256) - 1}")

    @impl Ecto.ParameterizedType
    def type(:string), do: :string
    def type(:boolean), do: :boolean
    def type(:uuid), do: Ecto.UUID
    def type(:date), do: :date
    def type(:date32), do: :date
    def type(:time), do: :time
    def type({:time64, _p}), do: :time_usec
    def type(:datetime), do: :naive_datetime
    def type({:datetime, _tz}), do: :utc_datetime
    def type({:datetime64, _p}), do: :naive_datetime_usec
    def type({:datetime64, _p, _tz}), do: :utc_datetime_usec
    def type({:fixed_string, _s}), do: :string
    def type(:json), do: :map
    def type({:json, _options}), do: :map
    def type(:dynamic), do: :any

    for size <- [8, 16, 32, 64, 128, 256] do
      def type(unquote(:"i#{size}")), do: :integer
      def type(unquote(:"u#{size}")), do: :integer
    end

    for size <- [32, 64] do
      def type(unquote(:"f#{size}")), do: :float
    end

    def type({:decimal, _p, _s}), do: :decimal

    for size <- [32, 64, 128, 256] do
      def type({unquote(:"decimal#{size}"), _s}) do
        :decimal
      end
    end

    def type({:array, type}), do: {:array, type(type)}
    def type({:nullable, type}), do: type(type)
    def type({:low_cardinality, type}), do: type(type)
    def type({:simple_aggregate_function, _name, type}), do: type(type)
    def type(:ring), do: {:array, type(:point)}
    def type(:polygon), do: {:array, type(:ring)}
    def type(:multipolygon), do: {:array, type(:polygon)}
    def type({enum, _mappings}) when enum in [:enum8, :enum16], do: :any
    def type(:ipv4), do: :any
    def type(:ipv6), do: :any
    def type(:point), do: :any
    def type({:tuple, _types}), do: :any
    def type({:map, _key_type, _value_type}), do: :map
    def type({:variant, _types}), do: :any

    @impl Ecto.ParameterizedType
    def init(opts) do
      clickhouse_type =
        opts[:raw] || opts[:type] ||
          raise ArgumentError, "keys :raw or :type not found in: #{inspect(opts)}"

      Ch.Types.decode(clickhouse_type)
    end

    @impl Ecto.ParameterizedType
    def load(value, _loader, _params), do: {:ok, value}

    @impl Ecto.ParameterizedType
    def dump(value, _dumper, _params), do: {:ok, value}

    @impl Ecto.ParameterizedType
    def cast(value, :string = type), do: Ecto.Type.cast(type, value)
    def cast(value, :boolean = type), do: Ecto.Type.cast(type, value)
    def cast(value, :uuid), do: Ecto.Type.cast(Ecto.UUID, value)
    def cast(value, :date = type), do: Ecto.Type.cast(type, value)
    def cast(value, :date32), do: Ecto.Type.cast(:date, value)
    def cast(value, :time = type), do: Ecto.Type.cast(type, value)
    def cast(value, {:time64, _p}), do: Ecto.Type.cast(:time_usec, value)
    def cast(value, :datetime), do: Ecto.Type.cast(:naive_datetime, value)
    def cast(value, {:datetime, _tz}), do: Ecto.Type.cast(:utc_datetime, value)
    def cast(value, {:datetime64, _p}), do: Ecto.Type.cast(:naive_datetime_usec, value)
    def cast(value, {:datetime64, _p, _tz}), do: Ecto.Type.cast(:utc_datetime_usec, value)
    def cast(value, {:fixed_string, _s}), do: Ecto.Type.cast(:string, value)
    def cast(value, :json), do: Ecto.Type.cast(:map, value)
    def cast(value, {:json, _options}), do: cast(value, :json)
    def cast(value, :dynamic), do: {:ok, value}

    for size <- [8, 16, 32, 64] do
      def cast(value, unquote(:"i#{size}")), do: Ecto.Type.cast(:integer, value)
      def cast(value, unquote(:"u#{size}")), do: Ecto.Type.cast(:integer, value)
    end

    for size <- [128, 256] do
      def cast(value, unquote(:"i#{size}")), do: cast_large_integer(value)
      def cast(value, unquote(:"u#{size}")), do: cast_large_integer(value)
    end

    for size <- [32, 64] do
      def cast(value, unquote(:"f#{size}")), do: Ecto.Type.cast(:float, value)
    end

    def cast(value, {:decimal = type, _p, _s}), do: Ecto.Type.cast(type, value)

    for size <- [32, 64, 128, 256] do
      def cast(value, {unquote(:"decimal#{size}"), _s}) do
        Ecto.Type.cast(:decimal, value)
      end
    end

    def cast(value, {:array, type}), do: cast_array(value, type)

    def cast(value, {:nullable, type}), do: cast(value, type)
    def cast(value, {:low_cardinality, type}), do: cast(value, type)
    def cast(value, {:simple_aggregate_function, _name, type}), do: cast(value, type)

    def cast(value, :ring), do: Ecto.Type.cast({:array, type(:point)}, value)
    def cast(value, :polygon), do: Ecto.Type.cast({:array, type(:ring)}, value)
    def cast(value, :multipolygon), do: Ecto.Type.cast({:array, type(:polygon)}, value)

    def cast(nil, _params), do: {:ok, nil}

    def cast(value, {enum, mappings}) when enum in [:enum8, :enum16] do
      result =
        case value do
          _ when is_integer(value) -> List.keyfind(mappings, value, 1, :error)
          _ when is_binary(value) -> List.keyfind(mappings, value, 0, :error)
          _ -> :error
        end

      case result do
        {_, _} -> {:ok, value}
        :error = e -> e
      end
    end

    def cast(value, :ipv4) do
      case value do
        {a, b, c, d}
        when is_integer(a) and a in 0..255 and is_integer(b) and b in 0..255 and
               is_integer(c) and c in 0..255 and is_integer(d) and d in 0..255 ->
          {:ok, value}

        _ when is_binary(value) ->
          with {:error = e, _reason} <- :inet.parse_ipv4_address(to_charlist(value)), do: e

        _ when is_list(value) ->
          with {:error = e, _reason} <- :inet.parse_ipv4_address(value), do: e

        _ ->
          :error
      end
    end

    def cast(value, :ipv6) do
      case value do
        {a, s, d, f, g, h, j, k}
        when is_integer(a) and a in 0..65535 and is_integer(s) and s in 0..65535 and
               is_integer(d) and d in 0..65535 and is_integer(f) and f in 0..65535 and
               is_integer(g) and g in 0..65535 and is_integer(h) and h in 0..65535 and
               is_integer(j) and j in 0..65535 and is_integer(k) and k in 0..65535 ->
          {:ok, value}

        _ when is_binary(value) ->
          with {:error = e, _reason} <- :inet.parse_ipv6_address(to_charlist(value)), do: e

        _ when is_list(value) ->
          with {:error = e, _reason} <- :inet.parse_ipv6_address(value), do: e

        _ ->
          :error
      end
    end

    def cast(value, :point) do
      case value do
        {x, y} when is_number(x) and is_number(y) -> {:ok, value}
        _ -> :error
      end
    end

    def cast(value, {:tuple, types}), do: cast_tuple(types, value)
    def cast(value, {:map, key_type, value_type}), do: cast_map(value, key_type, value_type)
    def cast(value, {:variant, types}), do: cast_variant(types, value)

    defp cast_large_integer(value)
         when is_binary(value) and byte_size(value) <= @max_integer_string_bytes do
      case Integer.parse(value) do
        {integer, ""} -> {:ok, integer}
        _ -> :error
      end
    end

    defp cast_large_integer(value), do: Ecto.Type.cast(:integer, value)

    defp cast_array(nil, _type), do: {:ok, nil}
    defp cast_array(values, type), do: cast_array(values, type, 0, [])

    defp cast_array([value | values], type, index, acc) do
      case cast(value, type) do
        {:ok, value} -> cast_array(values, type, index + 1, [value | acc])
        :error = error -> error
        {:error, errors} -> {:error, Keyword.update(errors, :source, [index], &[index | &1])}
      end
    end

    defp cast_array([], _type, _index, acc), do: {:ok, :lists.reverse(acc)}

    defp cast_array(%_{} = struct, type, index, acc) do
      case Enumerable.impl_for(struct) do
        nil -> :error
        _ -> cast_array(Enum.to_list(struct), type, index, acc)
      end
    end

    defp cast_array(_values, _type, _index, _acc), do: :error

    defp cast_tuple(types, values) when is_tuple(values) do
      cast_tuple(types, Tuple.to_list(values), [])
    end

    defp cast_tuple(types, values) when is_list(values) do
      cast_tuple(types, values, [])
    end

    defp cast_tuple(_types, _values), do: :error

    defp cast_tuple([type | types], [value | values], acc) do
      case cast(value, type) do
        {:ok, value} -> cast_tuple(types, values, [value | acc])
        :error = e -> e
      end
    end

    defp cast_tuple([], [], acc), do: {:ok, List.to_tuple(:lists.reverse(acc))}
    defp cast_tuple(_types, _values, _acc), do: :error

    defp cast_map(value, key_type, value_type) when is_map(value) do
      cast_map(Map.to_list(value), key_type, value_type)
    end

    defp cast_map(value, key_type, value_type) when is_list(value) do
      cast_map(value, key_type, value_type, [])
    end

    defp cast_map(_value, _key_type, _value_type), do: :error

    defp cast_map([{key, value} | kvs], key_type, value_type, acc) do
      with {:ok, key} <- cast(key, key_type),
           {:ok, value} <- cast(value, value_type) do
        cast_map(kvs, key_type, value_type, [{key, value} | acc])
      end
    end

    defp cast_map([], _key_type, _value_type, acc), do: {:ok, Map.new(acc)}
    defp cast_map(_kvs, _key_type, _value_type, _acc), do: :error

    defp cast_variant([type | types], value) do
      case cast(value, type) do
        {:ok, _value} = ok -> ok
        :error -> cast_variant(types, value)
      end
    end

    defp cast_variant([], _value), do: :error

    @impl Ecto.ParameterizedType
    def embed_as(_, _), do: :self

    @impl Ecto.ParameterizedType
    def equal?(a, b, _), do: a == b

    @impl Ecto.ParameterizedType
    def format(params) do
      "#Ch<#{Ch.Types.encode(params)}>"
    end
  end
end
