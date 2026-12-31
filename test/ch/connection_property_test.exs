defmodule Ch.ConnectionPropertyTest do
  use ExUnit.Case, async: true
  use ExUnitProperties

  setup do
    {:ok, pool: start_supervised!({Ch, database: Ch.Test.database()})}
  end

  describe "query params" do
    property "scalar params round-trip through ClickHouse", %{pool: pool} do
      check all {type, value, expected} <- scalar_param() do
        assert Ch.query!(pool, "SELECT {value:#{type}}", %{"value" => value}).rows == [[expected]]
      end
    end

    property "array params round-trip through ClickHouse", %{pool: pool} do
      check all {type, values, expected} <- array_param() do
        assert Ch.query!(pool, "SELECT {value:Array(#{type})}", %{"value" => values}).rows == [
                 [expected]
               ]
      end
    end
  end

  describe "RowBinary inserts" do
    property "rows encoded as RowBinary can be inserted and selected", %{pool: pool} do
      Ch.Test.query("""
      CREATE TABLE connection_property_rowbinary (
        id UInt8,
        name String,
        active Bool
      ) ENGINE Memory
      """)

      on_exit(fn -> Ch.Test.query("DROP TABLE connection_property_rowbinary") end)

      check all rows <- rowbinary_rows() do
        Ch.query!(pool, "TRUNCATE TABLE connection_property_rowbinary")

        rowbinary = Ch.RowBinary.encode_rows(rows, ["UInt8", "String", "Bool"])

        Ch.query!(pool, [
          "INSERT INTO connection_property_rowbinary FORMAT RowBinary\n" | rowbinary
        ])

        assert Ch.query!(pool, "SELECT * FROM connection_property_rowbinary ORDER BY id").rows ==
                 Enum.sort_by(rows, &List.first/1)
      end
    end
  end

  defp scalar_param do
    one_of([
      gen_constant("UInt8", integer(0..255)),
      gen_constant("Int16", integer(-32_768..32_767)),
      gen_constant("Bool", boolean()),
      gen_constant("String", safe_string()),
      gen_constant("Date", date_gen()),
      gen_constant("Date32", date32_gen()),
      gen_constant("Decimal(18, 4)", decimal_gen())
    ])
  end

  defp gen_constant(type, generator) do
    gen all value <- generator do
      expected =
        case type do
          "Decimal(18, 4)" -> Decimal.round(value, 4)
          _ -> value
        end

      {type, value, expected}
    end
  end

  defp array_param do
    one_of([
      gen_array("UInt8", integer(0..255)),
      gen_array("Int16", integer(-32_768..32_767)),
      gen_array("Bool", boolean()),
      gen_array("String", safe_string()),
      gen_array("Date", date_gen())
    ])
  end

  defp gen_array(type, generator) do
    gen all values <- list_of(generator, max_length: 8) do
      {type, values, values}
    end
  end

  defp rowbinary_rows do
    uniq_list_of(
      fixed_list([
        integer(0..255),
        safe_string(),
        boolean()
      ]),
      uniq_fun: &hd/1,
      min_length: 1,
      max_length: 12
    )
  end

  defp safe_string do
    string(:printable, max_length: 32)
  end

  defp date_gen do
    gen all days <- integer(0..20_000) do
      Date.add(~D[1970-01-01], days)
    end
  end

  defp date32_gen do
    gen all days <- integer(-25_567..120_529) do
      Date.add(~D[1970-01-01], days)
    end
  end

  defp decimal_gen do
    gen all sign <- member_of([1, -1]),
            coef <- integer(0..999_999_999),
            exp <- integer(-4..4) do
      Decimal.new(sign, coef, exp)
    end
  end
end
