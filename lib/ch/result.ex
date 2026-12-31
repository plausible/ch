defmodule Ch.Result do
  @moduledoc """
  The result of a successful query.
  """

  defstruct [:command, :num_rows, :columns, :types, :rows, :headers, :data]

  @typedoc """
  ## Fields

    * `:command` - The query command as an atom such as `:select` or `:insert`.
    * `:columns` - A list of column names.
    * `:types` - ClickHouse type names as strings in column order. Available for decoded
      `RowBinaryWithNamesAndTypes` responses and `nil` otherwise.
    * `:rows` - Decoded rows as a list of lists, with one value per column. For
      raw responses this field holds iodata, and for inserts it holds `nil`.
    * `:num_rows` - The number of fetched or affected rows.
    * `:headers` - The HTTP response headers.
    * `:data` - The raw response as iodata, when available.

  `Ch.HTTP.decode_response/4` leaves `:command` unset. For raw responses,
  it puts the bytes in `:data` and leaves `:rows` unset.

  When Ch decodes a `RowBinaryWithNamesAndTypes` response, it copies the strings in
  `:columns` and `:types`. Some binary values in `:rows` can share the response
  buffer, so holding on to one value can keep the entire buffer alive. Use
  `:binary.copy/1` on values you plan to keep after discarding the result.
  """
  @type t :: %__MODULE__{
          command: Ch.Query.command() | nil,
          num_rows: non_neg_integer | nil,
          columns: [String.t()] | nil,
          types: [String.t()] | nil,
          rows: [[term]] | iodata | nil,
          headers: Mint.Types.headers(),
          data: iodata | nil
        }
end
