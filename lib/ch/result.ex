defmodule Ch.Result do
  @moduledoc """
  Result struct returned from any successful query.
  """

  defstruct [:command, :num_rows, :columns, :types, :rows, :headers, :data]

  @typedoc """
  The Result struct.

  ## Fields

    * `:command` - An atom of the query command, for example: `:select`, `:insert`
    * `:columns` - A list of column names
    * `:types` - ClickHouse type names as strings in column order for decoded `RowBinaryWithNamesAndTypes` responses, or `nil` otherwise
    * `:rows` - A list of lists (each inner list corresponding to a row, each element in the inner list corresponds to a column)
    * `:num_rows` - The number of fetched or affected rows
    * `:headers` - The HTTP response headers
    * `:data` - The raw iodata from the response

  For decoded `RowBinaryWithNamesAndTypes` responses, the strings in `:columns`
  and `:types` are copied from the response buffer. Some binary values in
  `:rows` can share the backing buffer. Use `:binary.copy/1` on binary values
  you plan to keep after discarding the result.
  """
  @type t :: %__MODULE__{
          command: Ch.Query.command() | nil,
          num_rows: non_neg_integer | nil,
          columns: [String.t()] | nil,
          types: [String.t()] | nil,
          rows: [[term]] | iodata | nil,
          headers: Mint.Types.headers(),
          data: iodata
        }
end
