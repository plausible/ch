defmodule Ch do
  @moduledoc "Minimal HTTP ClickHouse client."
  alias Ch.{Connection, Query, Result}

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
      type: :keyword_list,
      type_spec: quote(do: Keyword.t()),
      type_doc: "`t:Keyword.t/0`",
      doc: "ClickHouse settings. Query settings override connection defaults."
    ]
  ]

  start_options = [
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
      type: :any,
      type_spec: quote(do: [:gen_tcp.connect_option() | :ssl.tls_client_option()]),
      type_doc: "list of `t::gen_tcp.connect_option/0` or `t::ssl.tls_client_option/0`",
      doc: "Options for the underlying transport. See `Mint.HTTP1.connect/4`."
    ],
    timeout: [
      type: :timeout,
      type_spec: quote(do: timeout()),
      type_doc: "`t:timeout/0`",
      doc: """
      Total time in milliseconds to wait for the HTTP response to the startup handshake or an idle ping.
      Defaults to `15_000` per response.
      """
    ]
  ]

  @start_options @common_options ++ start_options
  @start_schema NimbleOptions.new!(@start_options)
  @start_option_keys Keyword.keys(@start_schema.schema)

  query_options = [
    command: [
      type: {:custom, __MODULE__, :validate_command_option, []},
      type_spec: quote(do: Ch.Query.command()),
      type_doc: "`t:Ch.Query.command/0`",
      doc: "SQL command tag. Ch detects it from the statement when omitted."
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
    types: [
      type: {:list, :any},
      type_spec: quote(do: [String.t() | atom() | tuple()]),
      doc: "Column types for RowBinary encoding or decoding."
    ],
    names: [
      type: {:list, :any},
      type_spec: quote(do: [iodata()]),
      doc: "Column names for a RowBinaryWithNamesAndTypes INSERT. Requires matching `:types`."
    ],
    decode: [type: :boolean, doc: "Whether to decode the response. Defaults to `true`."],
    multipart: [
      type: :boolean,
      doc: "Whether to send the query as multipart/form-data. Defaults to `false`."
    ]
  ]

  @query_schema NimbleOptions.new!(@common_options ++ query_options)
  @query_option_keys Keyword.keys(@query_schema.schema)

  @typedoc "Options shared by `start_link/1` and `query/4`."
  @type common_option :: unquote(NimbleOptions.option_typespec(@common_options))

  @typedoc "Options for starting the connection pool. See `start_link/1`."
  @type start_option ::
          unquote(NimbleOptions.option_typespec(@start_schema))
          | DBConnection.start_option()

  @doc """
  Starts a connection pool.

  ## Options

  #{NimbleOptions.docs(@start_schema)}

  You can also pass `t:DBConnection.start_option/0` options. Use
  `validate_start_options/1` to check Ch options before starting the pool.
  """
  @doc since: "0.1.0"
  @spec start_link([start_option]) :: GenServer.on_start()
  def start_link(opts \\ []) do
    DBConnection.start_link(Connection, opts)
  end

  @doc """
  Returns a supervisor child specification for a connection pool.

  Pass the same options you would give to `start_link/1`.
  """
  @doc since: "0.1.0"
  @spec child_spec([start_option]) :: :supervisor.child_spec()
  def child_spec(opts) do
    DBConnection.child_spec(Connection, opts)
  end

  @typedoc """
  Options for executing a query.

  #{NimbleOptions.docs(@query_schema)}

  Also accepts `t:DBConnection.connection_option/0`.
  """
  @type query_option ::
          unquote(NimbleOptions.option_typespec(@query_schema))
          | DBConnection.connection_option()

  @doc """
  Runs a query and returns `{:ok, %Ch.Result{}}` on success or
  `{:error, Exception.t()}` on failure.

  See `t:query_option/0` for available options. Use `validate_query_options/1`
  to check Ch options before running the query.
  """
  @doc since: "0.1.0"
  @spec query(DBConnection.conn(), iodata, params, [query_option]) ::
          {:ok, Result.t()} | {:error, Exception.t()}
        when params: map | [term] | [row :: [term]]
  def query(conn, statement, params \\ [], opts \\ []) do
    query = Query.build(statement, opts)

    with {:ok, _query, result} <- DBConnection.execute(conn, query, params, opts) do
      {:ok, result}
    end
  end

  @doc """
  Runs a query and returns the result directly. If the query fails, this function
  raises the exception that `query/4` would return, such as `Ch.Error` for a
  ClickHouse error response.
  """
  @doc since: "0.1.0"
  @spec query!(DBConnection.conn(), iodata, params, [query_option]) :: Result.t()
        when params: map | [term] | [row :: [term]]
  def query!(conn, statement, params \\ [], opts \\ []) do
    query = Query.build(statement, opts)
    DBConnection.execute!(conn, query, params, opts)
  end

  @doc false
  @spec stream(DBConnection.t(), iodata, map | [term], [query_option]) :: Ch.Stream.t()
  def stream(conn, statement, params \\ [], opts \\ []) do
    query = Query.build(statement, opts)
    %Ch.Stream{conn: conn, query: query, params: params, opts: opts}
  end

  # TODO drop
  @doc false
  @spec run(DBConnection.conn(), (DBConnection.t() -> any), Keyword.t()) :: any
  def run(conn, f, opts \\ []) when is_function(f, 1) do
    DBConnection.run(conn, f, opts)
  end

  @doc """
  Validates Ch startup options.

  Returns `{:ok, validated_options}` or `{:error, %ArgumentError{}}` with a message
  describing the validation failure.

  Pass a keyword list containing only Ch startup options. To check the Ch keys
  in a list that also includes DBConnection or custom pool options, use
  `Keyword.take/2` with `start_option_keys/0`. Pass the full list to
  `start_link/1` or `child_spec/1`.

      iex> ch_opts = Keyword.take([hostname: "localhost", pool_size: 5], Ch.start_option_keys())
      [hostname: "localhost"]
      iex> Ch.validate_start_options(ch_opts)
      {:ok, [hostname: "localhost"]}
  """
  @spec validate_start_options(Keyword.t()) ::
          {:ok, [start_option]} | {:error, %ArgumentError{}}
  def validate_start_options(opts) do
    validate_options(opts, @start_schema)
  end

  @doc """
  Returns the option keys accepted by `validate_start_options/1`.

      iex> Keyword.take([hostname: "localhost", pool_size: 5], Ch.start_option_keys())
      [hostname: "localhost"]
  """
  @spec start_option_keys :: [atom]
  def start_option_keys, do: @start_option_keys

  @doc """
  Validates Ch query and stream options.

  Returns `{:ok, validated_options}` or `{:error, %ArgumentError{}}` with a message
  describing the validation failure.

  Pass a keyword list containing only Ch query options. To check the Ch keys in
  a list that also includes DBConnection options, use `Keyword.take/2` with the
  keys returned by `query_option_keys/0`. Pass the full list when running the
  query or stream.

      iex> ch_opts = Keyword.take([decode: false, timeout: 5_000], Ch.query_option_keys())
      [decode: false]
      iex> Ch.validate_query_options(ch_opts)
      {:ok, [decode: false]}
  """
  @spec validate_query_options(Keyword.t()) ::
          {:ok, [query_option]} | {:error, %ArgumentError{}}
  def validate_query_options(opts) do
    validate_options(opts, @query_schema)
  end

  @doc """
  Returns the option keys accepted by `validate_query_options/1`.

      iex> Keyword.take([decode: false, timeout: 5_000], Ch.query_option_keys())
      [decode: false]
  """
  @spec query_option_keys :: [atom]
  def query_option_keys, do: @query_option_keys

  defp validate_options(opts, schema) do
    with true <- Keyword.keyword?(opts),
         nil <- Enum.find(opts, &improper_list_option?/1) do
      case NimbleOptions.validate(opts, schema) do
        {:ok, validated} -> {:ok, validated}
        {:error, error} -> {:error, ArgumentError.exception(Exception.message(error))}
      end
    else
      false ->
        {:error, ArgumentError.exception("expected options to be a keyword list")}

      {key, _value} ->
        message = "invalid value for #{inspect(key)} option: expected a proper list"
        {:error, ArgumentError.exception(message)}
    end
  end

  # NimbleOptions enumerates these values, which raises if the list has an improper tail.
  defp improper_list_option?({_key, value}) when length(value) >= 0, do: false

  defp improper_list_option?({key, value}) do
    key in [:settings, :headers, :types, :names] and is_list(value)
  end

  @doc false
  def validate_command_option(command) do
    if is_atom(command) and not is_nil(command) do
      {:ok, command}
    else
      {:error, "expected a non-nil atom"}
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
