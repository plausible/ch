defmodule Ch.ExternalTableTest do
  use ExUnit.Case, async: true
  alias Ch.{ExternalTable, RowBinary}

  describe "new/3" do
    test "encodes a list of rows with RowBinary" do
      rows = [[1, "a"], [2, "b"]]
      table = ExternalTable.new(:ids, [id: "UInt64", name: :string], rows)

      assert %ExternalTable{
               name: "ids",
               structure: "`id` UInt64, `name` String",
               format: "RowBinary"
             } = table

      assert IO.iodata_to_binary(table.data) ==
               IO.iodata_to_binary(RowBinary.encode_rows(rows, ["UInt64", "String"]))
    end

    test "quotes column names" do
      table = ExternalTable.new(:t, [{"my id", "UInt8"}, {"a`b\\c", "String"}], [])
      assert table.structure == "`my id` UInt8, `a\\`b\\\\c` String"
    end

    test "validates columns" do
      assert_raise ArgumentError, ~r/at least one column/, fn ->
        ExternalTable.new(:ids, [], [])
      end

      for invalid_col <- [{"", "UInt8"}, {nil, "UInt8"}, {true, "UInt8"}, "UInt8"] do
        assert_raise ArgumentError, ~r/expected column/, fn ->
          ExternalTable.new(:ids, [invalid_col], [])
        end
      end
    end
  end

  describe "values/3" do
    test "encodes a flat list of values for a single column" do
      table = ExternalTable.values(:ids, :u64, [1, 2, 3])

      assert %ExternalTable{
               name: "ids",
               structure: "`_1` UInt64",
               format: "RowBinary"
             } = table

      assert IO.iodata_to_binary(table.data) ==
               IO.iodata_to_binary(RowBinary.encode_rows([[1], [2], [3]], ["UInt64"]))

      assert %ExternalTable{structure: "`_1` Nullable(String)"} =
               ExternalTable.values(:ids, {:nullable, :string}, ["a", nil])
    end

    test "rejects invalid types" do
      for invalid_type <- [nil, true, false, [id: "UInt64"]] do
        assert_raise FunctionClauseError, fn ->
          ExternalTable.values(:ids, invalid_type, [])
        end
      end
    end
  end

  describe "raw/4" do
    test "keeps the data as is" do
      assert %ExternalTable{name: "ids", structure: "id UInt64", format: "CSV", data: "1\n2\n"} =
               ExternalTable.raw(:ids, "id UInt64", "CSV", "1\n2\n")
    end
  end

  test "validates table names" do
    for name <- [:ids, "ids", "_ids", "IDS_2"] do
      assert %ExternalTable{} = ExternalTable.raw(name, "id UInt64", "CSV", "")
      assert %ExternalTable{} = ExternalTable.new(name, [id: "UInt64"], [])
      assert %ExternalTable{} = ExternalTable.values(name, "UInt64", [])
    end

    for name <- [
          "",
          "1ids",
          "my-ids",
          "ids\"; filename=\"x",
          "ids\r\n",
          "ids&a=b",
          "ìds",
          :"a b",
          nil,
          true,
          false,
          1
        ] do
      assert_raise ArgumentError, ~r/external table name/, fn ->
        ExternalTable.raw(name, "id UInt64", "CSV", "")
      end

      assert_raise ArgumentError, ~r/external table name/, fn ->
        ExternalTable.new(name, [id: "UInt64"], [])
      end

      assert_raise ArgumentError, ~r/external table name/, fn ->
        ExternalTable.values(name, "UInt64", [])
      end
    end
  end

  test "inspect hides raw data" do
    table = ExternalTable.values(:ids, "UInt64", [1, 2, 3])

    assert inspect(table) ==
             ~s(#Ch.ExternalTable<name: "ids", structure: "`_1` UInt64", format: "RowBinary", ...>)
  end
end
