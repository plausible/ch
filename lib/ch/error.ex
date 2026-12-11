defmodule Ch.Error do
  @moduledoc "An HTTP error response from the configured ClickHouse endpoint or an intermediary."
  defexception [:code, :message, :status, :headers]

  @typedoc """
  An error built by Ch from a complete HTTP response. See [ErrorCodes.cpp](https://github.com/ClickHouse/ClickHouse/blob/5ce532e6f930c6f7fbdfa98b0327cc007df894b7/src/Common/ErrorCodes.cpp#) for ClickHouse error codes.

  ## Fields

    * `:code` - The numeric ClickHouse error code from the response header, if available
    * `:message` - The HTTP response body
    * `:status` - The HTTP response status
    * `:headers` - The HTTP response headers with lowercase names, or `[]` if the response has no headers
  """
  @type t :: %__MODULE__{
          code: non_neg_integer | nil,
          message: binary(),
          status: Mint.Types.status(),
          headers: Mint.Types.headers()
        }

  @doc """
  Returns the query ID sent in the ClickHouse response, or `nil` if absent.
  """
  @spec query_id(t) :: String.t() | nil
  def query_id(%__MODULE__{headers: headers}) do
    case List.keyfind(headers || [], "x-clickhouse-query-id", 0) do
      {_, query_id} -> query_id
      nil -> nil
    end
  end

  @doc false
  @spec new(Mint.Types.status(), Mint.Types.headers(), iodata) :: t
  def new(status, headers, data) when is_integer(status) and is_list(headers) do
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
