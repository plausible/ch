defmodule Ch.Error do
  @moduledoc "Error struct for HTTP failures and client errors."
  defexception [:code, :message, :status, headers: []]

  @typedoc """
  The Error struct. See [ErrorCodes.cpp](https://github.com/ClickHouse/ClickHouse/blob/5ce532e6f930c6f7fbdfa98b0327cc007df894b7/src/Common/ErrorCodes.cpp#) for possible errors.

  ## Fields

    * `:code` - The numeric ClickHouse error code from the response header, if available
    * `:message` - The HTTP response body or the client error message
    * `:status` - The HTTP response status, or `nil` for client errors
    * `:headers` - The HTTP response headers with lowercase names, or an empty list for client errors
  """
  @type t :: %__MODULE__{
          code: non_neg_integer | nil,
          message: String.t(),
          status: Mint.Types.status() | nil,
          headers: Mint.Types.headers()
        }

  @doc false
  @spec new(Mint.Types.status(), Mint.Types.headers(), [binary | Mint.Types.headers()]) :: t
  def new(status, headers, data) do
    {body, trailers} = Enum.split_while(data, &is_binary/1)
    headers = headers ++ Enum.concat(trailers)

    %__MODULE__{
      status: status,
      headers: headers,
      code: exception_code(headers),
      message: IO.iodata_to_binary(body)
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
