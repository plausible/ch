defmodule Ch.Error do
  @moduledoc "Error struct for HTTP failures and client errors."
  defexception [:code, :message, :status, :headers, :name, :query_id]

  @typedoc """
  The Error struct. See [ErrorCodes.cpp](https://github.com/ClickHouse/ClickHouse/blob/5ce532e6f930c6f7fbdfa98b0327cc007df894b7/src/Common/ErrorCodes.cpp#) for possible errors.

  ## Fields

    * `:code` - The numeric ClickHouse error code from the response header, if available
    * `:message` - The HTTP response body or the client error message
    * `:status` - The HTTP response status, or `nil` for client errors
    * `:headers` - The HTTP response headers with lowercase names, or `nil` for client errors
    * `:name` - The symbolic ClickHouse error name from the plain-text response body, if available
    * `:query_id` - The query ID from the `x-clickhouse-query-id` response header, if available
  """
  @type t :: %__MODULE__{
          code: non_neg_integer | nil,
          message: String.t(),
          status: Mint.Types.status() | nil,
          headers: Mint.Types.headers() | nil,
          name: String.t() | nil,
          query_id: String.t() | nil
        }

  @typedoc "Category of a query failure returned by `kind/1`."
  @type kind :: :timeout | :pool_timeout | :connection | :server | :unknown

  @doc """
  Returns the symbolic ClickHouse error name, such as `"SYNTAX_ERROR"`, when
  present in the plain-text exception. This also works when the numeric error
  code header is missing.
  """
  @spec name(t()) :: String.t() | nil
  def name(%__MODULE__{name: name}) when is_binary(name), do: name
  def name(%__MODULE__{message: message}), do: exception_name(message)

  @doc """
  Returns the first HTTP response header value for the given case-insensitive
  name, or `nil` if absent. The value is returned as received. For example,
  `header(error, "Retry-After")` may return `"30"`.
  """
  @spec header(t(), String.t()) :: String.t() | nil
  def header(%__MODULE__{headers: headers}, name) do
    response_header(headers, String.downcase(name, :ascii))
  end

  @doc """
  Classifies an error returned by `Ch.query/4` or raised by `Ch.query!/4`.

    * `:timeout` - The transport reported a timeout.
    * `:pool_timeout` - DBConnection dropped the request from the queue or the
      deadline elapsed before checkout completed.
    * `:connection` - DBConnection, Mint's transport, or Mint's HTTP protocol
      reported a connection failure. A closed socket can also occur when a
      DBConnection deadline expires.
    * `:server` - An HTTP error response from ClickHouse or a proxy.
    * `:unknown` - Other errors, including local `Ch.Error` exceptions.
  """
  @spec kind(term()) :: kind()
  def kind(%Mint.TransportError{reason: reason}) when reason in [:timeout, :etimedout],
    do: :timeout

  def kind(%DBConnection.ConnectionError{reason: :queue_timeout}), do: :pool_timeout

  # DBConnection uses its default reason when checkout reaches the deadline.
  def kind(%DBConnection.ConnectionError{
        message: "connection not available because deadline reached while in queue"
      }),
      do: :pool_timeout

  def kind(%DBConnection.ConnectionError{}), do: :connection
  def kind(%Mint.TransportError{}), do: :connection
  def kind(%Mint.HTTPError{}), do: :connection

  def kind(%__MODULE__{status: status, code: code}) when is_integer(status) or is_integer(code),
    do: :server

  def kind(_error), do: :unknown

  @doc false
  @spec new(Mint.Types.status(), Mint.Types.headers(), iodata) :: t
  def new(status, headers, data) do
    message = IO.iodata_to_binary(data)

    %__MODULE__{
      status: status,
      headers: headers,
      message: message,
      code: exception_code(headers),
      name: exception_name(message),
      query_id: response_header(headers, "x-clickhouse-query-id")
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
