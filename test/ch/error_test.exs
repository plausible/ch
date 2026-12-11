defmodule Ch.ErrorTest do
  use ExUnit.Case, async: true

  alias Ch.Error

  test "preserves a response with an empty header list" do
    assert %Error{status: 503, headers: [], code: nil, message: "Unavailable"} =
             error = Error.new(503, [], ["Un", "available"])

    assert Error.query_id(error) == nil
  end

  test "reads the query ID even if the exception code is invalid" do
    for code <- ["invalid", "62extra", "-1"] do
      headers = [{"x-clickhouse-exception-code", code}, {"x-clickhouse-query-id", "test-id"}]
      assert %Error{code: nil, headers: ^headers} = error = Error.new(400, headers, [])
      assert Error.query_id(error) == "test-id"
    end
  end

  test "accepts a manually constructed exception with nil headers" do
    error = %Error{message: "manually constructed", headers: nil}

    assert Error.query_id(error) == nil
  end
end
