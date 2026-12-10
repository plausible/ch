defmodule Ch.ErrorTest do
  use ExUnit.Case, async: true

  alias Ch.Error

  test "returns no query ID for a client error" do
    error = Error.exception("prepared statements are not supported")

    assert Error.query_id(error) == nil
  end
end
