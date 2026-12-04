defmodule Ch.Error do
  @moduledoc "Error struct for HTTP failures and client errors."
  defexception [:code, :message, :status, :headers]

  @typedoc """
  The Error struct. See [ErrorCodes.cpp](https://github.com/ClickHouse/ClickHouse/blob/5ce532e6f930c6f7fbdfa98b0327cc007df894b7/src/Common/ErrorCodes.cpp#) for possible errors.

  ## Fields

    * `:code` - The numeric ClickHouse error code from the response header, if available
    * `:message` - The HTTP response body or the client error message
    * `:status` - The HTTP response status, or `nil` for client errors
    * `:headers` - The HTTP response headers with lowercase names, or `nil` for client errors
  """
  @type t :: %__MODULE__{
          code: non_neg_integer | nil,
          message: String.t(),
          status: Mint.Types.status() | nil,
          headers: Mint.Types.headers() | nil
        }

  @doc """
  Returns the symbolic ClickHouse error name, such as `"SYNTAX_ERROR"`, when
  present in the plain-text exception. This also works when the numeric error
  code header is missing.
  """
  @spec name(t) :: String.t() | nil
  def name(%__MODULE__{message: message}), do: exception_name(message)

  @doc """
  Returns the query ID sent in the ClickHouse response, or `nil` if absent.
  """
  @spec query_id(t) :: String.t() | nil
  def query_id(%__MODULE__{headers: headers}) do
    response_header(headers, "x-clickhouse-query-id")
  end

  @doc """
  Returns the first HTTP response header value for the given case-insensitive
  name, or `nil` if absent. The value is returned as received. For example,
  `header(error, "Retry-After")` may return `"30"`.
  """
  @spec header(t, String.t()) :: String.t() | nil
  def header(%__MODULE__{headers: headers}, name) do
    response_header(headers, String.downcase(name, :ascii))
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

  defp response_header(nil, _name), do: nil

  defp response_header(headers, name) do
    case List.keyfind(headers, name, 0) do
      {_, value} -> value
      nil -> nil
    end
  end

  defp exception_code(headers) do
    with value when is_binary(value) <- response_header(headers, "x-clickhouse-exception-code"),
         {code, ""} when code >= 0 <- Integer.parse(value) do
      code
    else
      _ -> nil
    end
  end

  @exception_prefix ~r/\ACode: \d+\. (?:DB::Exception:|Received from )/
  @name_at_end ~r/ \(([A-Z][A-Z0-9_]*)\)(?: \(version \d+(?:\.\d+)+(?: \([^()\r\n]*\))?\))?\s*\z/
  @name_before_stacktrace ~r/ \(([A-Z][A-Z0-9_]*)\), Stack trace \(when copying this message, always include the lines below\):\r?\n\r?\n/

  defp exception_name("Code: " <> _ = message) do
    if Regex.match?(@exception_prefix, message) do
      case Regex.run(@name_at_end, message, capture: :all_but_first) ||
             Regex.run(@name_before_stacktrace, message, capture: :all_but_first) do
        [name] -> name
        nil -> nil
      end
    end
  end

  defp exception_name(_message), do: nil
end
