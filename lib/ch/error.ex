defmodule Ch.Error do
  @moduledoc "Represents an HTTP failure or a client error."
  defexception [:code, :message, :status, :headers]

  @typedoc """
  ClickHouse lists its numeric error codes in [ErrorCodes.cpp](https://github.com/ClickHouse/ClickHouse/blob/5ce532e6f930c6f7fbdfa98b0327cc007df894b7/src/Common/ErrorCodes.cpp#).

  ## Fields

    * `:code` - The numeric ClickHouse error code from the response header, if available.
    * `:message` - The HTTP response body or the client error message.
    * `:status` - The HTTP response status, or `nil` for client errors.
    * `:headers` - The HTTP response headers with lowercase names, or `nil` for client errors.
  """
  @type t :: %__MODULE__{
          code: non_neg_integer | nil,
          message: String.t(),
          status: Mint.Types.status() | nil,
          headers: Mint.Types.headers() | nil
        }

  @doc """
  Returns the query ID sent in the ClickHouse response, or `nil` if absent.
  """
  @doc since: "0.10.0"
  @spec query_id(t) :: String.t() | nil
  def query_id(%__MODULE__{headers: headers}) do
    case List.keyfind(headers || [], "x-clickhouse-query-id", 0) do
      {_, query_id} -> query_id
      nil -> nil
    end
  end

  @doc false
  @spec new(Mint.Types.status(), Mint.Types.headers(), iodata) :: t
  def new(status, headers, data) do
    %__MODULE__{
      status: status,
      headers: headers,
      code: exception_code(headers),
      message: IO.iodata_to_binary(data)
    }
  end

  defp exception_code(headers) do
    with {_, value} <- List.keyfind(headers, "x-clickhouse-exception-code", 0),
         {code, ""} when code >= 0 <- Integer.parse(value) do
      code
    else
      _ -> nil
    end
  end
end
