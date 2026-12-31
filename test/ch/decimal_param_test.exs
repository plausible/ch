defmodule Ch.DecimalParamTest do
  use ExUnit.Case, async: true

  use ExUnitProperties

  setup do
    {:ok, conn: start_supervised!(Ch)}
  end

  test "decimal parameter boundaries", %{conn: conn} do
    max_integer = String.duplicate("9", 76)
    max_scale = "0." <> String.duplicate("0", 75) <> "1"

    assert_decimal_param(conn, Decimal.new("1.23"), "Decimal(76, 2)", Decimal.new("1.23"))
    assert_decimal_param(conn, Decimal.new("-1.23"), "Decimal(76, 2)", Decimal.new("-1.23"))

    assert_decimal_param(
      conn,
      Decimal.new(max_integer, max_digits: :infinity, max_exponent: :infinity),
      "Decimal(76, 0)",
      Decimal.new(max_integer, max_digits: :infinity, max_exponent: :infinity)
    )

    assert_decimal_param(
      conn,
      Decimal.new(1, 1, -76),
      "Decimal(76, 76)",
      Decimal.new(max_scale, max_digits: :infinity, max_exponent: :infinity)
    )
  end

  test "compact exponent Decimal params are not expanded before request" do
    encoded =
      encoded_decimal_param(
        Decimal.new("1e1000000", max_digits: :infinity, max_exponent: :infinity)
      )

    assert encoded =~ "1E+1000000"
    assert byte_size(encoded) < 300
  end

  test "decimal parameters reject over-limit values", %{conn: conn} do
    assert decimal_error(conn, Decimal.new(1, 1, 76), "Decimal(76, 0)") =~
             "value 1E+76 cannot be parsed as Decimal(76, 0)"

    assert decimal_error(
             conn,
             Decimal.new(String.duplicate("9", 77),
               max_digits: :infinity,
               max_exponent: :infinity
             ),
             "Decimal(76, 0)"
           ) =~
             "value 99999999999999999999999999999999999999999999999999999999999999999999999999999 cannot be parsed as Decimal(76, 0)"

    assert decimal_error(
             conn,
             Decimal.new("1e1000000", max_digits: :infinity, max_exponent: :infinity),
             "Decimal(76, 0)"
           ) =~
             "value 1E+1000000 cannot be parsed as Decimal(76, 0)"

    assert_raise ArgumentError, "ClickHouse Decimal values must be finite", fn ->
      decimal_error(conn, Decimal.new("NaN"), "Decimal(76, 0)")
    end

    assert_raise ArgumentError, "ClickHouse Decimal values must be finite", fn ->
      decimal_error(conn, Decimal.new("Infinity"), "Decimal(76, 0)")
    end
  end

  test "decimal parameters below declared scale round to zero", %{conn: conn} do
    assert_decimal_param(conn, Decimal.new(1, 1, -77), "Decimal(76, 76)", Decimal.new("0E-76"))
  end

  property "compact exponent Decimal integer params round-trip", %{conn: conn} do
    check all decimal <- compact_decimal_integer() do
      assert_decimal_param(conn, decimal, "Decimal(76, 0)", decimal)
    end
  end

  property "Decimal params with scale round-trip", %{conn: conn} do
    check all decimal <- decimal_with_scale() do
      assert_decimal_param(conn, decimal, "Decimal(76, 12)", decimal)
    end
  end

  defp assert_decimal_param(conn, decimal, type, expected) do
    assert %Ch.Result{rows: [[actual, ^type]]} =
             Ch.query!(
               conn,
               "select {d:#{type}} as x, toTypeName(x)",
               %{"d" => decimal}
             )

    assert Decimal.compare(actual, expected) == :eq
  end

  defp decimal_error(conn, decimal, type) do
    assert {:error, error} =
             Ch.query(
               conn,
               "select {d:#{type}}",
               %{"d" => decimal}
             )

    Exception.message(error)
  end

  defp compact_decimal_integer do
    gen all sign <- member_of([1, -1]),
            coef <- integer(1..9_999_999_999_999_999),
            exp <- integer(0..50) do
      Decimal.new(sign, coef, exp)
    end
  end

  defp decimal_with_scale do
    gen all sign <- member_of([1, -1]),
            coef <- integer(1..9_999_999_999_999),
            exp <- integer(-12..20) do
      Decimal.new(sign, coef, exp)
    end
  end

  defp encoded_decimal_param(decimal) do
    %{"param_d" => value} =
      Ch.HTTP.path(%{"d" => decimal})
      |> URI.parse()
      |> Map.fetch!(:query)
      |> URI.decode_query()

    value
  end
end
