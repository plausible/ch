defmodule Ch.ExternalTableTest do
  use ExUnit.Case, async: true
  alias Ch.{ExternalTable, Query, RowBinary}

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

  describe "encode" do
    test "sends external tables passed in positional params" do
      ids = ExternalTable.values(:ids, "UInt8", [1, 2])
      names = ExternalTable.raw("names", "name String", "CSV", "a\nb\n")
      sql = "select * from {$0:Identifier}, {$1:Identifier} where id = {$2:UInt8}"
      query = Query.build(sql)

      {query_params, headers, body} = DBConnection.Query.encode(query, [ids, names, 7], [])

      assert query_params == [
               {"ids_structure", "`_1` UInt8"},
               {"ids_format", "RowBinary"},
               {"names_structure", "name String"},
               {"names_format", "CSV"}
             ]

      assert IO.iodata_to_binary(body) ==
               multipart_body(headers, [
                 {~s[name="param_$0"], "ids"},
                 {~s[name="param_$1"], "names"},
                 {~s[name="param_$2"], "7"},
                 {~s[name="query"], sql},
                 {~s[name="ids"; filename="ids"], <<1, 2>>},
                 {~s[name="names"; filename="names"], "a\nb\n"}
               ])
    end

    test "sends external tables passed in named params (string and atom keys)" do
      ids = ExternalTable.values(:ids, "UInt8", [1, 2])
      sql = "select * from t where id in {ids:Identifier}"
      query = Query.build(sql)

      for params <- [%{"ids" => ids}, %{ids: ids}] do
        {query_params, headers, body} = DBConnection.Query.encode(query, params, [])

        assert query_params == [
                 {"ids_structure", "`_1` UInt8"},
                 {"ids_format", "RowBinary"}
               ]

        assert IO.iodata_to_binary(body) ==
                 multipart_body(headers, [
                   {~s[name="param_ids"], "ids"},
                   {~s[name="query"], sql},
                   {~s[name="ids"; filename="ids"], <<1, 2>>}
                 ])
      end
    end

    test "deduplicates an external table referenced multiple times" do
      ids = ExternalTable.values(:ids, "UInt8", [1, 2])
      sql = "select * from t where a in {$0:Identifier} or b in {$1:Identifier}"
      query = Query.build(sql)

      {query_params, headers, body} = DBConnection.Query.encode(query, [ids, ids], [])

      assert query_params == [
               {"ids_structure", "`_1` UInt8"},
               {"ids_format", "RowBinary"}
             ]

      assert IO.iodata_to_binary(body) ==
               multipart_body(headers, [
                 {~s[name="param_$0"], "ids"},
                 {~s[name="param_$1"], "ids"},
                 {~s[name="query"], sql},
                 {~s[name="ids"; filename="ids"], <<1, 2>>}
               ])
    end

    test "raises on duplicate table names with different data" do
      t1 = ExternalTable.values(:ids, "UInt8", [1])
      t2 = ExternalTable.values(:ids, "UInt8", [2])

      assert_raise ArgumentError, ~r/duplicate external table name "ids"/, fn ->
        DBConnection.Query.encode(Query.build("select 1"), [t1, t2], [])
      end
    end

    test "sends INSERT ... SELECT with a multipart body" do
      ids = ExternalTable.values(:ids, "UInt8", [1])
      sql = "insert into t select _1 from {$0:Identifier}"
      query = Query.build(sql)
      assert query.command == :insert

      {query_params, headers, body} = DBConnection.Query.encode(query, [ids], [])

      assert query_params == [
               {"ids_structure", "`_1` UInt8"},
               {"ids_format", "RowBinary"}
             ]

      assert IO.iodata_to_binary(body) ==
               multipart_body(headers, [
                 {~s[name="param_$0"], "ids"},
                 {~s[name="query"], sql},
                 {~s[name="ids"; filename="ids"], <<1>>}
               ])
    end

    test "can't be collected with Collectable Ch.stream" do
      ids = ExternalTable.values(:ids, "UInt8", [1])
      query = Query.build("insert into t select _1 from {$0:Identifier}")

      assert_raise ArgumentError, ~r/can't be sent with INSERT data/, fn ->
        DBConnection.Query.encode(query, {:stream, [ids]}, [])
      end
    end
  end

  describe "ClickHouse" do
    setup do
      {:ok, conn: start_supervised!({Ch, name: MyApp.ChPool, database: Ch.Test.database()})}
    end

    doctest Ch.ExternalTable

    test "filters by a list of ids", %{conn: conn} do
      ids = ExternalTable.new(:ids, [id: "UInt64"], Enum.map(1..100_000//2, &[&1]))

      assert %{rows: [[45_000, 2_475_000_000]]} =
               Ch.query!(
                 conn,
                 "SELECT count(), sum(number) FROM numbers({n:UInt64}) WHERE number > {min:UInt64} AND number IN {ids:Identifier}",
                 %{"n" => 1_000_000, "min" => 10_000, "ids" => ids}
               )
    end

    @tag :slow
    test "filters by a million ids", %{conn: conn} do
      ids = ExternalTable.values(:ids, "UInt64", Enum.to_list(1..2_000_000//2))

      assert %{rows: [[1_000_000]]} =
               Ch.query!(
                 conn,
                 "SELECT count() FROM numbers(3000000) WHERE number IN {$0:Identifier}",
                 [ids]
               )
    end

    test "empty table", %{conn: conn} do
      ids = ExternalTable.new(:ids, [id: "UInt64"], [])

      assert %{rows: [[0]]} =
               Ch.query!(
                 conn,
                 "SELECT count() FROM numbers(10) WHERE number IN {$0:Identifier}",
                 [ids]
               )
    end

    test "joins multiple tables", %{conn: conn} do
      users = ExternalTable.new(:users, [id: "UInt32", name: "String"], [[1, "ann"], [2, "bob"]])

      visits =
        ExternalTable.new(:visits, [user_id: "UInt32", page: "String"], [
          [1, "/a"],
          [2, "/b"],
          [1, "/c"],
          [3, "/d"]
        ])

      assert %{rows: [["ann", ["/a", "/c"]], ["bob", ["/b"]]]} =
               Ch.query!(
                 conn,
                 """
                 SELECT u.name, arraySort(groupArray(v.page))
                 FROM {visits:Identifier} AS v JOIN {users:Identifier} AS u ON u.id = v.user_id
                 GROUP BY u.name ORDER BY u.name
                 """,
                 %{"users" => users, "visits" => visits}
               )
    end

    test "raw CSV", %{conn: conn} do
      csv = "1,\"hello, world\"\n2,\"bye\"\n"

      table = ExternalTable.raw(:t, "id UInt8, s String", "CSV", csv)

      assert %{rows: [[1, "hello, world"], [2, "bye"]]} =
               Ch.query!(conn, "SELECT * FROM {$0:Identifier} ORDER BY id", [table])
    end

    test "external tables always use multipart, even with multipart: false", %{conn: conn} do
      ids = ExternalTable.values(:ids, "UInt64", [1])

      assert %{rows: [[1]]} =
               Ch.query!(conn, "SELECT * FROM {$0:Identifier}", [ids], multipart: false)
    end

    test "INSERT ... SELECT from an external table", %{conn: conn} do
      table = "external_insert_#{System.unique_integer([:positive])}"
      Ch.query!(conn, "CREATE TABLE #{table}(id UInt64, s String) ENGINE Memory")
      on_exit(fn -> Ch.Test.query("DROP TABLE #{table}") end)

      rows = ExternalTable.new(:rows, [id: "UInt64", s: "String"], [[1, "a"], [2, "b"]])

      Ch.query!(
        conn,
        "INSERT INTO {table:Identifier} SELECT id, concat(s, {suffix:String}) FROM {rows:Identifier}",
        %{"table" => table, "suffix" => "!", "rows" => rows}
      )

      assert %{rows: [[1, "a!"], [2, "b!"]]} =
               Ch.query!(conn, "SELECT * FROM #{table} ORDER BY id")
    end

    test "quoted column names", %{conn: conn} do
      table = ExternalTable.new(:t, [{"my id", "UInt8"}, {"a`b", "String"}], [[1, "x"]])

      assert %{columns: ["my id", "a`b"], rows: [[1, "x"]]} =
               Ch.query!(conn, "SELECT * FROM {$0:Identifier}", [table])
    end

    test "Collectable Ch.stream with external table raises before sending", %{conn: conn} do
      table = "external_insert_data_#{System.unique_integer([:positive])}"
      Ch.query!(conn, "CREATE TABLE #{table}(id UInt8) ENGINE Memory")
      on_exit(fn -> Ch.Test.query("DROP TABLE #{table}") end)
      ids = ExternalTable.values(:ids, "UInt8", [1])

      assert_raise ArgumentError, fn ->
        DBConnection.run(conn, fn conn ->
          Enum.into(
            [<<3>>],
            Ch.stream(conn, "INSERT INTO #{table} FORMAT RowBinary", [ids])
          )
        end)
      end

      assert %{rows: []} = Ch.query!(conn, "SELECT * FROM #{table}")
    end

    test "hides a real table with the same name", %{conn: conn} do
      table = "external_hidden_#{System.unique_integer([:positive])}"
      Ch.query!(conn, "CREATE TABLE #{table}(id UInt64) ENGINE Memory")
      on_exit(fn -> Ch.Test.query("DROP TABLE #{table}") end)
      Ch.query!(conn, "INSERT INTO #{table} VALUES (1)")

      external = ExternalTable.new(table, [id: "UInt64"], [[2]])

      assert %{rows: [[2]]} =
               Ch.query!(conn, "SELECT * FROM {$0:Identifier}", [external])

      assert %{rows: [[1]]} = Ch.query!(conn, "SELECT * FROM #{table}")
    end

    test "reuses the same external table across multiple params", %{conn: conn} do
      ids = ExternalTable.values(:ids, "UInt64", [1, 3])

      assert %{rows: [[1], [3], [6], [8]]} =
               Ch.query!(
                 conn,
                 """
                 SELECT number FROM numbers(10)
                 WHERE number IN {$0:Identifier} OR number - 5 IN {$1:Identifier}
                 ORDER BY number
                 """,
                 [ids, ids]
               )
    end

    test "Ch.stream", %{conn: conn} do
      ids = ExternalTable.values(:ids, "UInt64", [1, 2, 3])

      rows =
        DBConnection.run(conn, fn conn ->
          conn
          |> Ch.stream("SELECT _1 * 2 FROM {$0:Identifier} ORDER BY _1", [ids])
          |> Enum.flat_map(& &1.rows)
        end)

      assert rows == [[2], [4], [6]]
    end
  end

  defp multipart_body(headers, parts) do
    {"content-type", "multipart/form-data; boundary=\"" <> boundary} =
      List.keyfind(headers, "content-type", 0)

    boundary = String.trim_trailing(boundary, "\"")

    parts =
      Enum.map(parts, fn {disposition, value} ->
        "--#{boundary}\r\ncontent-disposition: form-data; #{disposition}\r\n\r\n#{value}\r\n"
      end)

    IO.iodata_to_binary([parts, "--#{boundary}--\r\n"])
  end
end
