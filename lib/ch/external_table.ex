defmodule Ch.ExternalTable do
  @moduledoc """
  A temporary table sent along with a query as
  [external data](https://clickhouse.com/docs/engines/table-engines/special/external-data).

  External tables are useful when a query needs a large set of values, for example
  filtering by hundreds of thousands or millions of ids. Such sets are too big for
  query parameters: URL parameters are limited by the maximum URL length and each
  `multipart: true` parameter is limited by the maximum size of a form field.

  Pass external tables as query parameters (referenced with `{name:Identifier}` or
  `{$0:Identifier}`). ClickHouse makes each table available under its name for the
  duration of that one query only:

      iex> ids = Ch.ExternalTable.values(:ids, "UInt64", [1, 3, 7])
      iex> sql = "SELECT count() FROM numbers({n:UInt64}) WHERE number IN {ids:Identifier}"
      iex> Ch.query!(MyApp.ChPool, sql, %{"ids" => ids, "n" => 5}).rows
      [[2]]

  Ch sends external tables as files in a `multipart/form-data` request body alongside
  the other query parameters, even when `multipart: false`.

  The request body can't hold both external tables and INSERT data. To insert the rows of
  an external table, use `INSERT INTO table SELECT ... FROM {ext:Identifier}`.

  > #### Name collisions {: .warning}
  >
  > An external table hides any real table with the same name in the current database,
  > without an error. Pick names that don't collide with tables the query reads,
  > or qualify real tables with their database name.
  """

  alias Ch.RowBinary

  @derive {Inspect, only: [:name, :structure, :format]}
  @enforce_keys [:name, :structure, :format, :data]
  defstruct [:name, :structure, :format, :data]

  @typedoc """
  An external table, built with `new/3`, `values/3`, or `raw/4`.

  Fields other than `:name` are private.
  """
  @type t :: %__MODULE__{name: String.t()}

  @typep column_type :: String.t() | atom | tuple
  @typep columns :: [{atom | String.t(), column_type}, ...]

  @doc """
  Builds an external table from rows, encoded with `Ch.RowBinary`.

  `columns` is a non-empty keyword list (or list of `{name, type}` tuples) of column names
  and ClickHouse types, e.g. `[id: "UInt64", name: "String"]` (strings or `Ch.Types` terms).

  `rows` is a list of rows, where each row is a list of column values in the order of
  `columns`. The data is encoded right away.

  ## Examples

      iex> users = Ch.ExternalTable.new(:users, [id: "UInt64", name: "String"], [[1, "ann"], [2, "bob"]])
      iex> Ch.query!(MyApp.ChPool, "SELECT name FROM {$0:Identifier} ORDER BY id", [users]).rows
      [["ann"], ["bob"]]

  """
  @spec new(atom | String.t(), columns, [[term]]) :: t
  def new(name, [_ | _] = columns, rows) when is_list(rows) do
    name = validate_name!(name)
    structure = Enum.map_join(columns, ", ", &column_definition/1)
    types = Enum.map(columns, fn {_name, type} -> type end)
    data = RowBinary.encode_rows(rows, types)
    %__MODULE__{name: name, structure: structure, format: "RowBinary", data: data}
  end

  def new(_name, [], rows) when is_list(rows) do
    raise ArgumentError, "external table must have at least one column"
  end

  @doc """
  Builds a single-column external table from a flat list of values, encoded with
  `Ch.RowBinary`.

  Values are stored in column `_1`. `type` is a ClickHouse type string or `Ch.Types` term.
  The data is encoded right away.

  ## Examples

      iex> ids = Ch.ExternalTable.values(:ids, "UInt64", [1, 2, 3])
      iex> Ch.query!(MyApp.ChPool, "SELECT sum(_1) FROM {$0:Identifier}", [ids]).rows
      [[6]]

  """
  @spec values(atom | String.t(), column_type, [term]) :: t
  def values(name, type, values)
      when (is_binary(type) or (is_atom(type) and type not in [nil, true, false]) or
              is_tuple(type)) and
             is_list(values) do
    name = validate_name!(name)
    structure = IO.iodata_to_binary(column_definition({:_1, type}))
    [enc_type] = RowBinary.encoding_types([type])
    data = encode_column(values, enc_type)
    %__MODULE__{name: name, structure: structure, format: "RowBinary", data: data}
  end

  @doc """
  Builds an external table from data that is already encoded in any
  [ClickHouse input format](https://clickhouse.com/docs/interfaces/formats).

  `structure` is the table structure as ClickHouse column definitions, e.g.
  `"id UInt64, name String"`, and `format` is the format of `data`, e.g. `"CSV"`,
  `"TabSeparated"`, `"RowBinary"`, or `"Parquet"`.

  `data` is the encoded data as `t:iodata/0`.

  ## Examples

      iex> ids = Ch.ExternalTable.raw(:ids, "id UInt64", "CSV", "1\\n2\\n3\\n")
      iex> Ch.query!(MyApp.ChPool, "SELECT id FROM {$0:Identifier} ORDER BY id", [ids]).rows
      [[1], [2], [3]]

  """
  @spec raw(atom | String.t(), String.t(), String.t(), iodata) :: t
  def raw(name, structure, format, data)
      when is_binary(structure) and is_binary(format) and (is_binary(data) or is_list(data)) do
    %__MODULE__{name: validate_name!(name), structure: structure, format: format, data: data}
  end

  defp encode_column([value | rest], type) do
    [RowBinary.encode(type, value) | encode_column(rest, type)]
  end

  defp encode_column([] = done, _type), do: done

  defp column_definition({name, type})
       when (is_atom(name) and name not in [nil, true, false]) or
              (is_binary(name) and byte_size(name) > 0) do
    type = if is_binary(type), do: type, else: Ch.Types.encode(type)
    escaped = String.replace(to_string(name), ["\\", "`"], &("\\" <> &1))
    [?`, escaped, "` ", type]
  end

  defp column_definition(other) do
    raise ArgumentError,
          "expected column to be a {name, type} tuple with a non-empty column name, " <>
            "got: #{inspect(other)}"
  end

  # The name is used in the `content-disposition` header of the multipart body
  # and in the `<name>_structure` and `<name>_format` URL parameters.
  defp validate_name!(name) when is_atom(name) and name not in [nil, true, false] do
    validate_name!(Atom.to_string(name))
  end

  defp validate_name!(name) when is_binary(name) do
    if name =~ ~r/\A[a-zA-Z_][a-zA-Z0-9_]*\z/, do: name, else: invalid_name!(name)
  end

  defp validate_name!(name), do: invalid_name!(name)

  defp invalid_name!(name) do
    raise ArgumentError,
          "external table name must be an atom or a string that starts with a letter or " <>
            "an underscore and contains only letters, digits, and underscores, got: #{inspect(name)}"
  end
end
