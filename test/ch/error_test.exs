defmodule Ch.ErrorTest do
  use ExUnit.Case, async: true

  alias Ch.Error

  test "extracts the outer exception name from a legacy error" do
    error =
      Error.exception(
        "Code: 636. DB::Exception: " <>
          "Code: 117. DB::Exception: Data is invalid. (INCORRECT_DATA) (version 26.7.1.1315). " <>
          "Cannot determine structure for (TABLE). (CANNOT_EXTRACT_TABLE_STRUCTURE) " <>
          "(version 26.7.1.1315 (official build))\n"
      )

    assert Error.name(error) == "CANNOT_EXTRACT_TABLE_STRUCTURE"
  end

  test "finds the exception name with a stack trace or without a version suffix" do
    message = "Code: 62. DB::Exception: Syntax error. (SYNTAX_ERROR)"

    trace =
      ", Stack trace (when copying this message, always include the lines below):\n\n" <>
        "0. DB::Exception::Exception() @ 0x0000000000000000\n" <>
        " (version 26.7.1.1315 (official build))\n"

    assert Error.name(Error.exception(message)) == "SYNTAX_ERROR"
    assert Error.name(Error.exception(message <> trace)) == "SYNTAX_ERROR"
  end

  test "leaves absent metadata as nil" do
    error = Error.exception("prepared statements are not supported")

    assert Error.name(error) == nil
    assert Error.query_id(error) == nil
    assert Error.header(error, "Retry-After") == nil
    assert Error.name(Error.exception("Code: 503. Proxy unavailable (BAD_GATEWAY)")) == nil

    assert Error.name(Error.exception("Code: 62. DB::Exception: Encountered (TABLE) at line 1")) ==
             nil

    assert Error.name(Error.exception("Code: 36. DB::Exception: Invalid byte " <> <<255>>)) == nil
  end

  test "classifies remaining connection and server exceptions and falls back for other errors" do
    assert Error.classify(%DBConnection.ConnectionError{}) == :connection
    assert Error.classify(%Mint.HTTPError{reason: :closed}) == :connection
    assert Error.classify(%Mint.TransportError{reason: :econnrefused}) == :connection
    assert Error.classify(%Mint.TransportError{reason: :etimedout}) == :timeout
    assert Error.classify(%Error{code: 62}) == :server
    assert Error.classify(Error.exception("prepared statements are not supported")) == :unknown
    assert Error.classify(RuntimeError.exception("timeout")) == :unknown
  end

  test "recognizes a checkout deadline without a DBConnection queue timeout reason" do
    error =
      DBConnection.ConnectionError.exception(
        "connection not available because deadline reached while in queue"
      )

    assert Error.classify(error) == :pool_timeout

    error =
      DBConnection.ConnectionError.exception(
        "connection is closed because of an error, disconnect or timeout"
      )

    assert Error.classify(error) == :connection
  end
end
