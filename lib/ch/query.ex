defmodule Ch.Query do
  @moduledoc "Holds an SQL statement and the options Ch uses to send it and decode the response."
  defstruct [:statement, :command, :decode, :multipart]

  @typedoc """
  ## Fields

    * `:statement` - The SQL statement as `t:iodata/0`.
    * `:command` - The SQL command type, detected by Ch or set explicitly.
    * `:decode` - Whether to decode the response. Defaults to `true`.
    * `:multipart` - Forces `multipart/form-data` encoding for query parameters. Defaults to
      `false`. Queries with `Ch.ExternalTable` parameters always use multipart.
  """
  @type t :: %__MODULE__{
          statement: iodata,
          command: command,
          decode: boolean,
          multipart: boolean
        }

  @doc false
  @spec build(iodata, [Ch.query_option()]) :: t
  def build(statement, opts \\ []) do
    command = Keyword.get(opts, :command) || extract_command(statement)
    decode = Keyword.get(opts, :decode, true)
    multipart = Keyword.get(opts, :multipart, false)

    %__MODULE__{
      statement: statement,
      command: command,
      decode: decode,
      multipart: multipart
    }
  end

  statements = [
    {"SELECT", :select},
    {"INSERT", :insert},
    {"CREATE", :create},
    {"ALTER", :alter},
    {"DELETE", :delete},
    {"SYSTEM", :system},
    {"SHOW", :show},
    # as of ClickHouse 24.11, WITH is only allowed in SELECT
    # https://clickhouse.com/docs/en/sql-reference/statements/select/with/
    {"WITH", :select},
    {"GRANT", :grant},
    {"EXPLAIN", :explain},
    {"REVOKE", :revoke},
    {"UPDATE", :update},
    {"ATTACH", :attach},
    {"CHECK", :check},
    {"DESCRIBE", :describe},
    {"DETACH", :detach},
    {"DROP", :drop},
    {"EXISTS", :exists},
    {"KILL", :kill},
    {"OPTIMIZE", :optimize},
    {"RENAME", :rename},
    {"EXCHANGE", :exchange},
    {"SET", :set},
    {"TRUNCATE", :truncate},
    {"USE", :use},
    {"WATCH", :watch},
    {"MOVE", :move},
    {"UNDROP", :undrop}
  ]

  command_union =
    statements
    |> Enum.map(fn {_, command} -> command end)
    |> Enum.uniq()
    |> Enum.reduce(&{:|, [], [&1, &2]})

  @typedoc """
  Atom representing the type of SQL command.

  Ch detects the command from the start of the SQL statement unless you set the
  `:command` option. For example, `"SELECT ..."` yields `:select`.
  """
  @type command :: unquote(command_union)

  defp extract_command(statement)

  for {statement, command} <- statements do
    defp extract_command(unquote(statement) <> _), do: unquote(command)
    defp extract_command(unquote(String.downcase(statement)) <> _), do: unquote(command)
  end

  defp extract_command(<<whitespace, rest::bytes>>) when whitespace in [?\s, ?\t, ?\n] do
    extract_command(rest)
  end

  defp extract_command([first_segment | _] = statement) do
    extract_command(first_segment) || extract_command(IO.iodata_to_binary(statement))
  end

  defp extract_command(_other), do: nil
end

defimpl DBConnection.Query, for: Ch.Query do
  @dialyzer :no_improper_lists
  alias Ch.{ExternalTable, Query, Result, RowBinary}

  @spec parse(Query.t(), [Ch.query_option()]) :: Query.t()
  def parse(query, _opts), do: query

  @spec describe(Query.t(), [Ch.query_option()]) :: Query.t()
  def describe(query, _opts), do: query

  # stream: insert init
  @spec encode(Query.t(), {:stream, term}, [Ch.query_option()]) ::
          {:stream, {[{String.t(), String.t()}], Mint.Types.headers(), iodata}}
  def encode(query, {:stream, params}, opts) do
    {:stream, encode_request(query, params, opts, true)}
  end

  # stream: insert data chunk or stop
  @spec encode(Query.t(), {:stream, ref, data}, [Ch.query_option()]) :: {:stream, ref, data}
        when ref: Mint.Types.request_ref(), data: iodata | :eof | :abort
  def encode(_query, {:stream, ref, data}, _opts) do
    {:stream, ref, data}
  end

  @spec encode(Query.t(), params, [Ch.query_option()]) ::
          {query_params, Mint.Types.headers(), body}
        when params: map | [term] | [row :: [term]],
             query_params: [{String.t(), String.t()}],
             body: iodata

  def encode(query, params, opts), do: encode_request(query, params, opts, false)

  defp encode_request(%Query{command: :insert} = query, params, opts, stream?) do
    cond do
      names = Keyword.get(opts, :names) ->
        types = Keyword.fetch!(opts, :types)
        header = RowBinary.encode_names_and_types(names, types)
        data = RowBinary.encode_rows(params, types)
        {_query_params = [], headers(opts), [query.statement, ?\n, header | data]}

      types = Keyword.get(opts, :types) ->
        data = RowBinary.encode_rows(params, types)
        {_query_params = [], headers(opts), [query.statement, ?\n | data]}

      true ->
        encode_query(query, params, opts, stream?)
    end
  end

  defp encode_request(query, params, opts, stream?) do
    encode_query(query, params, opts, stream?)
  end

  defp encode_query(query, params, opts, stream?) do
    {pairs, {tables, _by_name}} = query_params(params)
    types = Keyword.get(opts, :types)
    default_format = if types, do: "RowBinary", else: "RowBinaryWithNamesAndTypes"
    format = Keyword.get(opts, :format) || default_format
    defaults = [{"x-clickhouse-format", format}]

    cond do
      stream? and tables != [] ->
        raise ArgumentError,
              "external tables can't be sent with INSERT data, " <>
                "use INSERT ... SELECT from an external table instead"

      query.command == :insert and tables == [] ->
        {pairs, headers(opts), query.statement}

      query.multipart == true or tables != [] ->
        {query_params, content_type, body} =
          encode_multipart(query.statement, pairs, is_map(params), Enum.reverse(tables))

        {query_params, headers(opts, defaults ++ [{"content-type", content_type}]), body}

      true ->
        {pairs, headers(opts, defaults), query.statement}
    end
  end

  defp encode_multipart(statement, pairs, named?, tables) do
    boundary = "ChFormBoundary" <> Base.url_encode64(:crypto.strong_rand_bytes(24))
    content_type = "multipart/form-data; boundary=\"#{boundary}\""
    enc_boundary = "--#{boundary}\r\n"

    params =
      for {key, value} <- pairs do
        name = if named?, do: URI.encode_www_form(key), else: key
        multipart_part(enc_boundary, name, value)
      end

    query = multipart_part(enc_boundary, "query", statement)

    # The filename is what makes ClickHouse treat a part as a table rather than a parameter.
    files =
      for %ExternalTable{name: name, data: data} <- tables do
        multipart_part(enc_boundary, name, data, ["; filename=\"", name, "\""])
      end

    query_params =
      Enum.flat_map(tables, fn %ExternalTable{name: name, structure: structure, format: format} ->
        [{name <> "_structure", structure}, {name <> "_format", format}]
      end)

    {query_params, content_type, [params, query, files, "--#{boundary}--\r\n"]}
  end

  defp multipart_part(boundary, name, value, filename \\ []) do
    [
      boundary,
      "content-disposition: form-data; name=\"",
      name,
      ?",
      filename,
      "\r\n\r\n",
      value,
      "\r\n"
    ]
  end

  defp query_params(params) when is_map(params) do
    Enum.map_reduce(params, {[], %{}}, fn {key, value}, tables ->
      query_param("param_#{key}", value, tables)
    end)
  end

  defp query_params(params) when is_list(params) do
    positional_params(params, 0, {[], %{}})
  end

  defp positional_params([value | rest], idx, tables) do
    {pair, tables} = query_param("param_$#{idx}", value, tables)
    {pairs, tables} = positional_params(rest, idx + 1, tables)
    {[pair | pairs], tables}
  end

  defp positional_params([], _idx, tables), do: {[], tables}

  defp query_param(key, %ExternalTable{name: name} = table, tables) do
    {{key, name}, register_table(name, table, tables)}
  end

  defp query_param(key, value, tables) do
    {{key, encode_param(value)}, tables}
  end

  defp register_table(name, table, {tables_rev, by_name} = state) do
    case Map.fetch(by_name, name) do
      {:ok, ^table} ->
        state

      {:ok, _other} ->
        raise ArgumentError, "duplicate external table name #{inspect(name)}"

      :error ->
        {[table | tables_rev], Map.put(by_name, name, table)}
    end
  end

  # stream: select result
  @spec decode(Query.t(), result, [Ch.query_option()]) :: result when result: Result.t()
  def decode(_query, %Result{} = result, _opts), do: result
  # stream: insert result
  @spec decode(Query.t(), ref, [Ch.query_option()]) :: ref when ref: Mint.Types.request_ref()
  def decode(_query, ref, _opts) when is_reference(ref), do: ref

  @spec decode(Query.t(), [response], [Ch.query_option()]) :: Result.t()
        when response: Mint.Types.status() | Mint.Types.headers() | binary
  def decode(%Query{command: :insert}, responses, _opts) do
    [_status, headers | _data] = responses

    num_rows =
      if summary = get_header(headers, "x-clickhouse-summary") do
        summary = Jason.decode!(summary)

        if written_rows = Map.get(summary, "written_rows") do
          String.to_integer(written_rows)
        end
      end

    %Result{num_rows: num_rows, rows: nil, command: :insert, headers: headers}
  end

  def decode(%Query{decode: false, command: command}, responses, _opts) when is_list(responses) do
    # TODO potentially fails on x-progress-headers
    [_status, headers | data] = responses
    %Result{rows: data, data: data, command: command, headers: headers}
  end

  def decode(%Query{command: command}, responses, opts) when is_list(responses) do
    # TODO potentially fails on x-progress-headers
    [_status, headers | data] = responses

    case get_header(headers, "x-clickhouse-format") do
      "RowBinary" ->
        types = Keyword.fetch!(opts, :types)
        rows = data |> IO.iodata_to_binary() |> RowBinary.decode_rows(types)
        %Result{num_rows: length(rows), rows: rows, command: command, headers: headers}

      "RowBinaryWithNamesAndTypes" ->
        [names, types | rows] =
          data |> IO.iodata_to_binary() |> RowBinary.decode_names_and_types_and_rows()

        %Result{
          num_rows: length(rows),
          columns: names,
          types: types,
          rows: rows,
          command: command,
          headers: headers
        }

      _other ->
        %Result{rows: data, data: data, command: command, headers: headers}
    end
  end

  defp get_header(headers, key) do
    case List.keyfind(headers, key, 0) do
      {_, value} -> value
      nil = not_found -> not_found
    end
  end

  defp encode_param(n) when is_integer(n), do: Integer.to_string(n)
  defp encode_param(f) when is_float(f), do: Float.to_string(f)

  # TODO possibly speed up
  # For more info see
  # https://clickhouse.com/docs/en/interfaces/http#tabs-in-url-parameters
  # "escaped" format is the same as https://clickhouse.com/docs/en/interfaces/formats#tabseparated-data-formatting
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

  @spec headers(Keyword.t(), Mint.Types.headers()) :: Mint.Types.headers()
  defp headers(opts, defaults \\ []) do
    headers =
      opts
      |> Keyword.get(:headers, [])
      |> Enum.map(fn {name, value} -> {String.downcase(name), value} end)

    Enum.reduce(defaults, headers, fn {name, value}, headers ->
      if List.keymember?(headers, name, 0), do: headers, else: [{name, value} | headers]
    end)
  end
end

defimpl String.Chars, for: Ch.Query do
  def to_string(%{statement: statement}) do
    IO.iodata_to_binary(statement)
  end
end
