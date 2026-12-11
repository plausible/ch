defmodule Ch.ErrorTest do
  use ExUnit.Case, async: true

  alias Ch.Error

  test "returns no query ID for a manually constructed exception" do
    error = Error.exception("manually constructed")

    assert Error.query_id(error) == nil
  end
end
