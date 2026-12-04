defmodule Ch.QueryTest do
  use ExUnit.Case,
    async: true,
    parameterize: [%{query_options: []}, %{query_options: [multipart: true]}]

  alias Ch.{Query, RowBinary}

  @insert_prefixes [
    "Insert",
    "\r\n\f\vInSeRt",
    "/* trace */ INSERT",
    "-- trace\r\ninsert",
    "# trace\nINSERT",
    "/* outer /* nested */ trace */\r\n-- trace\n\tInsert",
    ["/", ["* trace *", ?/], ["\r", ?\n], ["I", [?n | "Se"]], "Rt"]
  ]

  setup ctx do
    {:ok, query_options: ctx[:query_options] || []}
  end

  test "to_string" do
    query = Query.build(["select ", 1 + ?0, ?+, 2 + ?0])
    assert to_string(query) == "select 1+2"
  end

  describe "command" do
    test "without command provided" do
      assert Query.build("select 1+2").command == :select
      assert Query.build("SELECT 1+2").command == :select
      assert Query.build("   select 1+2").command == :select
      assert Query.build("\t\n\t\nSELECT 1+2").command == :select

      assert Query.build("""

             select 1+2
             """).command == :select

      assert Query.build(["select 1+2"]).command == :select
      assert Query.build([?S, ?E, ?L | "ECT 1"]).command == :select

      assert Query.build("with insert as (select 1) select * from insert").command == :select
      assert Query.build("insert into table(a, b) values(1, 2)").command == :insert

      assert Query.build("insert into table(a, b) select b, c from table2 where b = 'update'").command ==
               :insert
    end

    test "with nil command provided" do
      assert Query.build("select 1+2", command: nil).command == :select
    end

    test "with command provided" do
      assert Query.build("select 1+2", command: :custom).command == :custom
    end

    test "mixed-case keywords" do
      for {statement, command} <- [
            {"Select 1+2", :select},
            {"InSeRt INTO table VALUES (1)", :insert},
            {"CrEaTe TABLE table (x UInt8) ENGINE = Memory", :create},
            {"AlTeR TABLE table ADD COLUMN y UInt8", :alter},
            {"DeScRiBe TABLE table", :describe},
            {"WiTh 1 AS x SELECT x", :select}
          ] do
        assert Query.build(statement).command == command
      end
    end

    test "leading SQL whitespace and comments" do
      for prefix <- [
            " \t\n\r\f\v",
            "/* trace */",
            "/* outer /* nested */ trace */",
            "-- trace\n",
            "-- trace\r\n",
            "// trace\n",
            "# trace\n",
            "#! trace\n",
            "\r\n/* first */\t-- second\r\n# third\n/* fourth */\f"
          ] do
        assert Query.build(prefix <> "Insert INTO table FORMAT RowBinary").command == :insert
      end

      assert Query.build("SELECT/* trace */ 1").command == :select
      assert Query.build("INSERT-- trace\nINTO table FORMAT RowBinary").command == :insert
    end

    test "comments and keywords crossing iodata segments" do
      for statement <- [
            [[], ["In", [?s | "Er"]], "T INTO table FORMAT RowBinary"],
            ["/", "* trace *", "/", "I", "nsert INTO table FORMAT RowBinary"],
            ["/", ["* outer /", "* nested *", "/ trace *", ?/], "In", "sert INTO table"],
            ["-", ["- trace", [?\r | "\n"]], [?I, ?n, ?s | "ert INTO table"]],
            [?#, " trace\n", [?I, ?n | "sert INTO table"]],
            [?\r, ?\n, [?/, ?* | " trace */"], ?I, ?n | "sert INTO table"]
          ] do
        assert Query.build(statement).command == :insert
      end
    end

    test "keyword prefixes are not commands" do
      for statement <- [
            "INSERTION INTO table FORMAT RowBinary",
            "insert_extra INTO table FORMAT RowBinary",
            "INSERT$foo INTO table FORMAT RowBinary",
            "SELECTED 1",
            "select1",
            "WITHIN something",
            ["INSERT", "ION INTO table FORMAT RowBinary"],
            [["select"] | "_extra 1"]
          ] do
        assert Query.build(statement).command == nil
      end
    end

    test "empty and comment-only statements fail clearly" do
      for statement <- [
            "",
            " \t\n\r\f\v",
            "/* trace */",
            "-- trace",
            "-- trace\rINSERT INTO table FORMAT RowBinary",
            "# trace\n",
            "/* first */\r\n-- second\n",
            [[], "/*", [" trace ", "*/"], "\r\n"]
          ] do
        assert_raise ArgumentError, ~r/SQL|statement|comment/, fn -> Query.build(statement) end
      end
    end

    test "unterminated leading block comments fail clearly" do
      for statement <- ["/* trace", "/* outer /* inner */", ["/", ["* trace", ?*]]] do
        assert_raise ArgumentError, ~r/SQL|statement|comment/, fn -> Query.build(statement) end
      end
    end

    test "explicit command overrides detection" do
      assert Query.build("INSERTION INTO table FORMAT RowBinary", command: :insert).command ==
               :insert

      assert Query.build("/* custom SQL", command: :insert).command == :insert
    end
  end

  describe "insert encoding" do
    test "RowBinary retains rows with supported command prefixes", %{query_options: query_options} do
      for prefix <- @insert_prefixes do
        statement = [prefix, " INTO table FORMAT RowBinary"]
        query = Query.build(statement, query_options)

        assert {[], _headers, body} =
                 DBConnection.Query.encode(query, [[123], [42]], types: ["UInt8"])

        assert IO.iodata_to_binary(body) == IO.iodata_to_binary([statement, ?\n, <<123, 42>>])
      end
    end

    test "RowBinaryWithNamesAndTypes retains the header and rows", %{query_options: query_options} do
      names = ["x"]
      types = ["UInt8"]
      header = RowBinary.encode_names_and_types(names, types)

      for prefix <- ["Insert", "/* trace */ INSERT", ["--", " trace\r\n", "In", "sert"]] do
        statement = [prefix, " INTO table FORMAT RowBinaryWithNamesAndTypes"]
        query = Query.build(statement, query_options)

        assert {[], _headers, body} =
                 DBConnection.Query.encode(query, [[123]], names: names, types: types)

        assert IO.iodata_to_binary(body) == IO.iodata_to_binary([statement, ?\n, header, <<123>>])
      end
    end

    test "raw binary, iodata and enumerable retain their payload", %{query_options: query_options} do
      for prefix <- ["Insert", "\r\n/* trace */ INSERT", ["-- trace", "\nI", "nsert"]],
          data <- [<<123, 42>>, [<<123>>, [42]], Stream.map([123, 42], &<<&1>>)] do
        statement = [prefix, " INTO table FORMAT RowBinary"]
        query = Query.build(statement, Keyword.put(query_options, :encode, false))
        assert {[], _headers, body} = DBConnection.Query.encode(query, data, [])

        body = if is_list(body), do: body, else: Enum.to_list(body)
        assert IO.iodata_to_binary(body) == IO.iodata_to_binary([statement, ?\n, <<123, 42>>])
      end
    end

    test "unrecognized commands with insert payloads fail with an actionable error", %{
      query_options: query_options
    } do
      statement = "INSERTION INTO table FORMAT RowBinary"

      for {params, build_options, encode_options} <- [
            {[[123]], [], [types: ["UInt8"]]},
            {[[123]], [], [names: ["x"], types: ["UInt8"]]},
            {<<123>>, [encode: false], []},
            {[<<123>>], [encode: false], []},
            {Stream.map([123], &<<&1>>), [encode: false], []},
            {{:stream, []}, [encode: false], []}
          ] do
        query = Query.build(statement, Keyword.merge(query_options, build_options))

        assert_raise ArgumentError, ~r/command: :insert/, fn ->
          DBConnection.Query.encode(query, params, encode_options)
        end
      end
    end

    test "unrecognized commands retain ordinary query parameters", %{query_options: query_options} do
      for {params, encode, expected_params} <- [
            {%{"value" => 123}, true, [{"param_value", "123"}]},
            {%{"value" => 123}, false, [{"param_value", "123"}]},
            {[123], true, [{"param_$0", "123"}]},
            {[[123]], true, [{"param_$0", "[123]"}]}
          ] do
        query =
          Query.build("CUSTOM {$0:Array(UInt8)}", Keyword.put(query_options, :encode, encode))

        {url_params, _headers, body} = DBConnection.Query.encode(query, params, types: ["UInt8"])

        if query.multipart do
          assert url_params == []
          body = IO.iodata_to_binary(body)
          assert body =~ "CUSTOM {$0:Array(UInt8)}"

          for {name, value} <- expected_params do
            assert body =~ ~s(name="#{name}")
            assert body =~ "\r\n\r\n#{value}\r\n"
          end
        else
          assert url_params == expected_params
          assert body == query.statement
        end
      end
    end

    test "explicit insert command retains rows when detection is unavailable", %{
      query_options: query_options
    } do
      statement = "INSERTION INTO table FORMAT RowBinary"
      query = Query.build(statement, Keyword.put(query_options, :command, :insert))
      assert {[], _headers, body} = DBConnection.Query.encode(query, [[123]], types: ["UInt8"])
      assert IO.iodata_to_binary(body) == statement <> "\n" <> <<123>>
    end
  end

  # adapted from https://github.com/elixir-ecto/postgrex/blob/master/test/query_test.exs
  describe "query" do
    setup do
      {:ok, conn: start_supervised!({Ch, database: Ch.Test.database()})}
    end

    test "iodata", %{conn: conn, query_options: query_options} do
      assert [[123]] =
               Ch.query!(conn, ["S", ?E, ["LEC" | "T"], " ", ~c"123"], [], query_options).rows
    end

    test "RowBinary inserts store rows with supported command prefixes", %{
      conn: conn,
      query_options: query_options
    } do
      table = create_insert_table(conn, query_options)

      for prefix <- @insert_prefixes do
        Ch.query!(conn, "TRUNCATE TABLE #{table}", [], query_options)
        statement = [prefix, " INTO #{table} FORMAT RowBinary"]

        assert %Ch.Result{command: :insert} =
                 Ch.query!(
                   conn,
                   statement,
                   [[123], [42]],
                   Keyword.put(query_options, :types, ["UInt8"])
                 )

        assert Ch.query!(conn, "SELECT x FROM #{table} ORDER BY x", [], query_options).rows ==
                 [[42], [123]]
      end
    end

    test "commented RowBinaryWithNamesAndTypes insert stores rows", %{
      conn: conn,
      query_options: query_options
    } do
      table = create_insert_table(conn, query_options)
      statement = "/* trace */\r\nInsert INTO #{table} FORMAT RowBinaryWithNamesAndTypes"
      opts = Keyword.merge(query_options, names: ["x"], types: ["UInt8"])
      Ch.query!(conn, statement, [[123], [42]], opts)

      assert Ch.query!(conn, "SELECT x FROM #{table} ORDER BY x", [], query_options).rows ==
               [[42], [123]]
    end

    test "raw inserts store binary, iodata and enumerable payloads", %{
      conn: conn,
      query_options: query_options
    } do
      table = create_insert_table(conn, query_options)
      opts = Keyword.put(query_options, :encode, false)

      for {prefix, data} <- [
            {"Insert", <<123, 42>>},
            {"\r\n/* trace */ INSERT", [<<123>>, [42]]},
            {["-- trace\r", "\nIn", "sert"], Stream.map([123, 42], &<<&1>>)}
          ] do
        Ch.query!(conn, "TRUNCATE TABLE #{table}", [], query_options)
        Ch.query!(conn, [prefix, " INTO #{table} FORMAT RowBinary"], data, opts)

        assert Ch.query!(conn, "SELECT x FROM #{table} ORDER BY x", [], query_options).rows ==
                 [[42], [123]]
      end
    end

    test "decode basic types", %{conn: conn, query_options: query_options} do
      assert [[nil]] = Ch.query!(conn, "SELECT NULL", [], query_options).rows
      assert [[true, false]] = Ch.query!(conn, "SELECT true, false", [], query_options).rows
      assert [["e"]] = Ch.query!(conn, "SELECT 'e'::char", [], query_options).rows
      assert [["ẽ"]] = Ch.query!(conn, "SELECT 'ẽ'::char", [], query_options).rows
      assert [[42]] = Ch.query!(conn, "SELECT 42", [], query_options).rows
      assert [[42.0]] = Ch.query!(conn, "SELECT 42::float", [], query_options).rows
      assert [[42.0]] = Ch.query!(conn, "SELECT 42.0", [], query_options).rows
      # TODO [[:NaN]] ?
      assert [[nil]] = Ch.query!(conn, "SELECT 'NaN'::float", [], query_options).rows
      # TODO [[:int]] ?
      assert [[nil]] = Ch.query!(conn, "SELECT 'inf'::float", [], query_options).rows
      # TODO [[:"-inf"]] ?
      assert [[nil]] = Ch.query!(conn, "SELECT '-inf'::float", [], query_options).rows
      assert [["ẽric"]] = Ch.query!(conn, "SELECT 'ẽric'", [], query_options).rows
      assert [["ẽric"]] = Ch.query!(conn, "SELECT 'ẽric'::varchar", [], query_options).rows
      # TODO
      # assert [[<<1, 2, 3>>]] = Ch.query!(conn, "SELECT '\\001\\002\\003'::bytea").rows
    end

    test "decode numeric", %{conn: conn, query_options: query_options} do
      assert [[Decimal.new("42.0000000000")]] ==
               Ch.query!(conn, "SELECT 42::numeric(10,10)", [], query_options).rows
    end

    @tag skip: true
    test "decode json/jsonb", %{conn: conn, query_options: query_options} do
      assert_raise ArgumentError, "Object('json') type is not supported", fn ->
        assert [[%{"foo" => 42}]] ==
                 Ch.query!(conn, "SELECT '{\"foo\": 42}'::json", [], query_options).rows
      end
    end

    test "decode uuid", %{conn: conn, query_options: query_options} do
      uuid = <<160, 238, 188, 153, 156, 11, 78, 248, 187, 109, 107, 185, 189, 56, 10, 17>>

      assert [[^uuid]] =
               Ch.query!(
                 conn,
                 "SELECT 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::UUID",
                 [],
                 query_options
               ).rows
    end

    test "result types distinguish UUIDs from fixed strings", %{
      conn: conn,
      query_options: query_options
    } do
      sql = """
      SELECT
        '30313233-3435-3637-3839-616263646566'::UUID AS id,
        '0123456789abcdef'::FixedString(16) AS label
      """

      assert %Ch.Result{
               columns: ["id", "label"],
               types: ["UUID", "FixedString(16)"],
               rows: [["0123456789abcdef", "0123456789abcdef"]]
             } = Ch.query!(conn, sql, [], query_options)
    end

    # https://clickhouse.com/docs/sql-reference/data-types/time
    @tag :time
    test "decode time", %{conn: conn, query_options: query_options} do
      settings = [enable_time_time64_type: 1]

      times = [
        %{value: "00:00:00", expected: ~T[00:00:00]},
        %{value: "12:34:56", expected: ~T[12:34:56]},
        %{value: "23:59:59", expected: ~T[23:59:59]}
      ]

      for time <- times do
        %{value: value, expected: expected} = time

        assert Ch.query!(
                 conn,
                 "SELECT '#{value}'::time",
                 [],
                 Keyword.merge(query_options, settings: settings)
               ).rows ==
                 [[expected]]

        assert Ch.query!(
                 conn,
                 "SELECT {time:Time}",
                 %{"time" => expected},
                 Keyword.merge(query_options, settings: settings)
               ).rows ==
                 [[expected]]
      end

      # ClickHouse supports Time values of [-999:59:59, 999:59:59]
      # and Elixir's Time supports values of [00:00:00, 23:59:59]
      # so we raise an error when ClickHouse's Time value is out of Elixir's Time range

      assert_raise ArgumentError,
                   "ClickHouse Time value -1.0 (seconds) is out of Elixir's Time range (00:00:00.000000 - 23:59:59.999999)",
                   fn ->
                     Ch.query!(
                       conn,
                       "SELECT '-00:00:01'::time",
                       [],
                       Keyword.merge(query_options, settings: settings)
                     )
                   end

      assert_raise ArgumentError,
                   "ClickHouse Time value 3599999.0 (seconds) is out of Elixir's Time range (00:00:00.000000 - 23:59:59.999999)",
                   fn ->
                     Ch.query!(
                       conn,
                       "SELECT '999:59:59'::time",
                       [],
                       Keyword.merge(query_options, settings: settings)
                     )
                   end

      assert_raise ArgumentError,
                   "ClickHouse Time value -3599999.0 (seconds) is out of Elixir's Time range (00:00:00.000000 - 23:59:59.999999)",
                   fn ->
                     Ch.query!(
                       conn,
                       "SELECT '-999:59:59'::time",
                       [],
                       Keyword.merge(query_options, settings: settings)
                     )
                   end

      # ** (Ch.Error) Code: 457. DB::Exception: Value 12:34:56.123456 cannot be parsed as Time for query parameter 'time'
      #               because it isn't parsed completely: only 8 of 15 bytes was parsed: 12:34:56. (BAD_QUERY_PARAMETER)
      #               (version 25.6.3.116 (official build))
      assert_raise Ch.Error, ~r/only 8 of 15 bytes was parsed/, fn ->
        Ch.query!(
          conn,
          "SELECT {time:Time}",
          %{"time" => ~T[12:34:56.123456]},
          Keyword.merge(query_options, settings: settings)
        )
      end
    end

    # https://clickhouse.com/docs/sql-reference/data-types/time64
    @tag :time
    test "decode time64", %{conn: conn, query_options: query_options} do
      settings = [enable_time_time64_type: 1]

      times = [
        %{value: "00:00:00.000000000", precision: 0, expected: ~T[00:00:00]},
        %{value: "12:34:56.123456789", precision: 0, expected: ~T[12:34:56]},
        %{value: "23:59:59.999999999", precision: 0, expected: ~T[23:59:59]},
        %{value: "12:34:56.123456789", precision: 1, expected: ~T[12:34:56.1]},
        %{value: "23:59:59.999999999", precision: 1, expected: ~T[23:59:59.9]},
        %{value: "12:34:56.123456789", precision: 2, expected: ~T[12:34:56.12]},
        %{value: "23:59:59.999999999", precision: 2, expected: ~T[23:59:59.99]},
        %{value: "12:34:56.123456789", precision: 3, expected: ~T[12:34:56.123]},
        %{value: "23:59:59.999999999", precision: 3, expected: ~T[23:59:59.999]},
        %{value: "12:34:56.123456789", precision: 4, expected: ~T[12:34:56.1234]},
        %{value: "23:59:59.999999999", precision: 4, expected: ~T[23:59:59.9999]},
        %{value: "12:34:56.001200000", precision: 4, expected: ~T[12:34:56.0012]},
        %{value: "12:34:56.123456789", precision: 5, expected: ~T[12:34:56.12345]},
        %{value: "23:59:59.999999999", precision: 5, expected: ~T[23:59:59.99999]},
        %{value: "12:34:56.123456789", precision: 6, expected: ~T[12:34:56.123456]},
        %{value: "12:34:56.123000", precision: 6, expected: ~T[12:34:56.123000]},
        %{value: "12:34:56.000123000", precision: 6, expected: ~T[12:34:56.000123]},
        %{value: "00:00:00.000000000", precision: 6, expected: ~T[00:00:00.000000]},
        %{value: "12:34:56.123456789", precision: 6, expected: ~T[12:34:56.123456]},
        %{value: "00:00:00.123000", precision: 6, expected: ~T[00:00:00.123000]},
        %{value: "00:00:00.000123000", precision: 6, expected: ~T[00:00:00.000123]},
        %{value: "23:59:59.999999999", precision: 6, expected: ~T[23:59:59.999999]},
        %{value: "12:34:56.123456789", precision: 7, expected: ~T[12:34:56.123456]},
        %{value: "12:34:56.123456789", precision: 8, expected: ~T[12:34:56.123456]},
        %{value: "12:34:56.123456789", precision: 9, expected: ~T[12:34:56.123456]},
        %{value: "23:59:59.999999999", precision: 9, expected: ~T[23:59:59.999999]}
      ]

      for time <- times do
        %{value: value, precision: precision, expected: expected} = time

        assert Ch.query!(
                 conn,
                 "SELECT '#{value}'::time64(#{precision})",
                 [],
                 Keyword.merge(query_options, settings: settings)
               ).rows ==
                 [[expected]]

        assert Ch.query!(
                 conn,
                 "SELECT {time:time64(#{precision})}",
                 %{"time" => expected},
                 Keyword.merge(query_options, settings: settings)
               ).rows ==
                 [[expected]]
      end

      # ClickHouse supports Time64 values of [-999:59:59.999999999, 999:59:59.999999999]
      # and Elixir's Time supports values of [00:00:00.000000, 23:59:59.999999]
      # so we raise an error when ClickHouse's Time64 value is out of Elixir's Time range

      assert_raise ArgumentError,
                   "ClickHouse Time value -1.0 (seconds) is out of Elixir's Time range (00:00:00.000000 - 23:59:59.999999)",
                   fn ->
                     Ch.query!(
                       conn,
                       "SELECT '-00:00:01.000'::time64(6)",
                       [],
                       Keyword.merge(query_options, settings: settings)
                     )
                   end

      assert_raise ArgumentError,
                   "ClickHouse Time value 3599999.999999 (seconds) is out of Elixir's Time range (00:00:00.000000 - 23:59:59.999999)",
                   fn ->
                     Ch.query!(
                       conn,
                       "SELECT '999:59:59.999999999'::time64(6)",
                       [],
                       Keyword.merge(query_options, settings: settings)
                     )
                   end

      assert_raise ArgumentError,
                   "ClickHouse Time value -3599999.999999 (seconds) is out of Elixir's Time range (00:00:00.000000 - 23:59:59.999999)",
                   fn ->
                     Ch.query!(
                       conn,
                       "SELECT '-999:59:59.999999999'::time64(6)",
                       [],
                       Keyword.merge(query_options, settings: settings)
                     )
                   end
    end

    test "decode arrays", %{conn: conn, query_options: query_options} do
      assert [[[]]] = Ch.query!(conn, "SELECT []", [], query_options).rows
      assert [[[1]]] = Ch.query!(conn, "SELECT [1]", [], query_options).rows
      assert [[[1, 2]]] = Ch.query!(conn, "SELECT [1,2]", [], query_options).rows
      assert [[[[0], [1]]]] = Ch.query!(conn, "SELECT [[0],[1]]", [], query_options).rows
      assert [[[[0]]]] = Ch.query!(conn, "SELECT [[0]]", [], query_options).rows
    end

    test "decode tuples", %{conn: conn, query_options: query_options} do
      assert [[{"Hello", 123}]] = Ch.query!(conn, "select ('Hello', 123)", [], query_options).rows

      assert [[{"Hello", 123}]] =
               Ch.query!(conn, "select ('Hello' as a, 123 as b)", [], query_options).rows

      assert [[{"Hello", 123}]] =
               Ch.query!(conn, "select ('Hello' as a_, 123 as b)", [], query_options).rows

      # TODO
      # assert [[{"Hello", 123}]] = Ch.query!(conn, "select ('Hello' as a$, 123 as b)", [], query_options).rows
    end

    test "decode network types", %{conn: conn, query_options: query_options} do
      assert [[{127, 0, 0, 1} = ipv4]] =
               Ch.query!(conn, "SELECT '127.0.0.1'::inet4", [], query_options).rows

      assert :inet.ntoa(ipv4) == ~c"127.0.0.1"

      assert [[{0, 0, 0, 0, 0, 0, 0, 1} = ipv6]] =
               Ch.query!(conn, "SELECT '::1'::inet6", [], query_options).rows

      assert :inet.ntoa(ipv6) == ~c"::1"

      assert [[ipv6]] =
               Ch.query!(conn, "SELECT '2001:44c8:129:2632:33:0:252:2'::inet6", [], query_options).rows

      assert :inet.ntoa(ipv6) == ~c"2001:44c8:129:2632:33:0:252:2"
    end

    test "decoded binaries copy behaviour", %{conn: conn, query_options: query_options} do
      text = "hello world"
      assert [[bin]] = Ch.query!(conn, "SELECT {$0:String}", [text], query_options).rows
      assert :binary.referenced_byte_size(bin) == :binary.referenced_byte_size("hello world")

      # For OTP 20+ refc binaries up to 64 bytes might be copied during a GC
      text = String.duplicate("hello world", 6)
      assert [[bin]] = Ch.query!(conn, "SELECT {$0:String}", [text], query_options).rows
      assert :binary.referenced_byte_size(bin) == byte_size(text)
    end

    test "encode basic types", %{conn: conn, query_options: query_options} do
      # TODO
      # assert [[nil, nil]] = query("SELECT $1::text, $2::int", [nil, nil])
      assert [[true, false]] =
               Ch.query!(conn, "SELECT {$0:bool}, {$1:Bool}", [true, false], query_options).rows

      assert [["ẽ"]] = Ch.query!(conn, "SELECT {$0:char}", ["ẽ"], query_options).rows
      assert [[42]] = Ch.query!(conn, "SELECT {$0:int}", [42], query_options).rows

      assert [[42.0, 43.0]] =
               Ch.query!(conn, "SELECT {$0:float}, {$1:float}", [42, 43.0], query_options).rows

      assert [[nil, nil]] =
               Ch.query!(conn, "SELECT {$0:float}, {$1:float}", ["NaN", "nan"], query_options).rows

      assert [[nil]] = Ch.query!(conn, "SELECT {$0:float}", ["inf"], query_options).rows
      assert [[nil]] = Ch.query!(conn, "SELECT {$0:float}", ["-inf"], query_options).rows
      assert [["ẽric"]] = Ch.query!(conn, "SELECT {$0:varchar}", ["ẽric"], query_options).rows

      assert [[<<1, 2, 3>>]] =
               Ch.query!(conn, "SELECT {$0:bytea}", [<<1, 2, 3>>], query_options).rows
    end

    test "encode numeric", %{conn: conn, query_options: query_options} do
      nums = [
        {"42", "numeric(2,0)"},
        {"0.4242", "numeric(4,4)"},
        {"42.4242", "numeric(6,4)"},
        {"1.001", "numeric(4,3)"},
        {"1.00123", "numeric(6,5)"},
        {"0.01", "numeric(3,2)"},
        {"0.00012345", "numeric(9,8)"},
        {"1000000000", "numeric(10,0)"},
        {"1000000000.0", "numeric(11,1)"},
        {"123456789123456789123456789", "numeric(27,0)"},
        {"123456789123456789123456789.123456789", "numeric(36,9)"},
        {"1.1234500000", "numeric(11,10)"},
        {"1.0000000000", "numeric(11,10)"},
        {"1.111101", "numeric(7,6)"},
        {"1.1111111101", "numeric(11,10)"},
        {"1.11110001", "numeric(9,8)"},
        # {"NaN", "numeric(1,0)"},
        {"-42", "numeric(2,0)"}
      ]

      Enum.each(nums, fn {num, type} ->
        dec = Decimal.new(num, max_digits: :infinity, max_exponent: :infinity)
        assert [[dec]] == Ch.query!(conn, "SELECT {$0:#{type}}", [dec], query_options).rows
      end)
    end

    test "encode integers and floats as numeric", %{conn: conn, query_options: query_options} do
      dec = Decimal.new(1)
      assert [[dec]] == Ch.query!(conn, "SELECT {$0:numeric(1,0)}", [1], query_options).rows

      dec = Decimal.from_float(1.0)
      assert [[dec]] == Ch.query!(conn, "SELECT {$0:numeric(2,1)}", [1.0], query_options).rows
    end

    @tag skip: true
    test "encode json/jsonb", %{conn: conn, query_options: query_options} do
      json = %{"foo" => 42}
      assert [[json]] == Ch.query!(conn, "SELECT {$0::json}", [json], query_options).rows
    end

    test "encode uuid", %{conn: conn, query_options: query_options} do
      # TODO
      uuid = <<0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15>>
      uuid_hex = "00010203-0405-0607-0809-0a0b0c0d0e0f"
      assert [[^uuid]] = Ch.query!(conn, "SELECT {$0:UUID}", [uuid_hex], query_options).rows
    end

    test "encode arrays", %{conn: conn, query_options: query_options} do
      assert [[[]]] = Ch.query!(conn, "SELECT {$0:Array(integer)}", [[]], query_options).rows
      assert [[[1]]] = Ch.query!(conn, "SELECT {$0:Array(integer)}", [[1]], query_options).rows

      assert [[[1, 2]]] =
               Ch.query!(conn, "SELECT {$0:Array(integer)}", [[1, 2]], query_options).rows

      assert [[["1"]]] = Ch.query!(conn, "SELECT {$0:Array(String)}", [["1"]], query_options).rows
      assert [[[true]]] = Ch.query!(conn, "SELECT {$0:Array(Bool)}", [[true]], query_options).rows

      assert [[[~D[2023-01-01]]]] =
               Ch.query!(conn, "SELECT {$0:Array(Date)}", [[~D[2023-01-01]]], query_options).rows

      assert [[[Ch.Test.to_clickhouse_naive(conn, ~N[2023-01-01 12:00:00])]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:Array(DateTime)}",
                 [[~N[2023-01-01 12:00:00]]],
                 query_options
               ).rows

      assert [[[~U[2023-01-01 12:00:00Z]]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:Array(DateTime('UTC'))}",
                 [[~N[2023-01-01 12:00:00]]],
                 query_options
               ).rows

      assert [[[~N[2023-01-01 12:00:00]]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:Array(DateTime)}",
                 [[~U[2023-01-01 12:00:00Z]]],
                 query_options
               ).rows

      assert [[[~U[2023-01-01 12:00:00Z]]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:Array(DateTime('UTC'))}",
                 [[~U[2023-01-01 12:00:00Z]]],
                 query_options
               ).rows

      assert [[[[0], [1]]]] =
               Ch.query!(conn, "SELECT {$0:Array(Array(integer))}", [[[0], [1]]], query_options).rows

      assert [[[[0]]]] =
               Ch.query!(conn, "SELECT {$0:Array(Array(integer))}", [[[0]]], query_options).rows

      # assert [[[1, nil, 3]]] = Ch.query!(conn, "SELECT {$0:Array(integer)}", [[1, nil, 3]], query_options).rows
    end

    test "encode datetimes close to unix epoch", %{conn: conn, query_options: query_options} do
      assert [[~U[1970-01-01 00:00:00Z]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:DateTime('UTC')}",
                 [~U[1970-01-01 00:00:00Z]],
                 query_options
               ).rows

      assert [[~U[1970-01-01 00:00:00.001Z]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:DateTime64(3, 'UTC')}",
                 [~U[1970-01-01 00:00:00.001Z]],
                 query_options
               ).rows

      assert [[~U[1969-12-31 23:59:59Z]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:DateTime64(0, 'UTC')}",
                 [~U[1969-12-31 23:59:59Z]],
                 query_options
               ).rows

      # This is currently blocked on https://github.com/ClickHouse/ClickHouse/issues/96745
      # assert [[~U[1969-12-31 23:59:59.500Z]]] ==
      #          Ch.query!(
      #            conn,
      #            "SELECT {$0:DateTime64(3, 'UTC')}",
      #            [~U[1969-12-31 23:59:59.500Z]],
      #            query_options
      #          ).rows

      assert [[~U[1969-12-31 23:59:58.500Z]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:DateTime64(3, 'UTC')}",
                 [~U[1969-12-31 23:59:58.500Z]],
                 query_options
               ).rows

      # 1000 to 9999 seconds after the epoch: a four-digit integer part would be read as a year
      for dt <- [~U[1970-01-01 00:16:40.000000Z], ~U[1970-01-01 00:26:40.123456Z]] do
        assert [[^dt]] =
                 Ch.query!(conn, "SELECT {$0:DateTime64(6, 'UTC')}", [dt], query_options).rows

        assert [[[^dt]]] =
                 Ch.query!(conn, "SELECT {$0:Array(DateTime64(6, 'UTC'))}", [[dt]], query_options).rows
      end

      assert [[~U[1969-12-31 21:13:20.000Z]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:DateTime64(3, 'UTC')}",
                 [~U[1969-12-31 21:13:20.000Z]],
                 query_options
               ).rows
    end

    test "encode network types", %{conn: conn, query_options: query_options} do
      # TODO, or wrap in custom struct like in postgrex
      # assert [["127.0.0.1/32"]] =
      #          Ch.query!(conn, "SELECT {$0:inet4}::text", [{127, 0, 0, 1}], query_options).rows

      assert [[{127, 0, 0, 1}]] =
               Ch.query!(conn, "SELECT {$0:text}::inet4", ["127.0.0.1"], query_options).rows

      assert [[{0, 0, 0, 0, 0, 0, 0, 1}]] =
               Ch.query!(conn, "SELECT {$0:text}::inet6", ["::1"], query_options).rows
    end

    test "result struct", %{conn: conn, query_options: query_options} do
      assert {:ok, res} = Ch.query(conn, "SELECT 123 AS a, 456 AS b", [], query_options)
      assert %Ch.Result{} = res
      assert res.command == :select
      assert res.columns == ["a", "b"]
      assert res.num_rows == 1
    end

    test "empty result struct", %{conn: conn, query_options: query_options} do
      assert %Ch.Result{} =
               res = Ch.query!(conn, "select number, 'a' as b from numbers(0)", [], query_options)

      assert res.command == :select
      assert res.columns == ["number", "b"]
      assert res.types == ["UInt64", "String"]
      assert res.rows == []
      assert res.num_rows == 0
    end

    test "result types require a decoded RowBinary header", %{
      conn: conn,
      query_options: query_options
    } do
      assert %Ch.Result{types: nil, rows: [[1]]} =
               Ch.query!(conn, "SELECT 1", [], Keyword.put(query_options, :types, ["UInt8"]))

      assert %Ch.Result{types: nil} =
               Ch.query!(conn, "SELECT 1", [], Keyword.put(query_options, :decode, false))
    end

    test "error struct", %{conn: conn, query_options: query_options} do
      assert {:error, %Ch.Error{}} = Ch.query(conn, "SELECT 123 + 'a'", [], query_options)
    end

    test "error code", %{conn: conn, query_options: query_options} do
      assert {:error, %Ch.Error{code: 62}} = Ch.query(conn, "wat", [], query_options)
    end

    test "mixed-case x-clickhouse-format overrides the default", %{
      conn: conn,
      query_options: query_options
    } do
      for header_name <- [
            "x-clickhouse-format",
            "X-ClickHouse-Format",
            "x-ClIcKhOuSe-FoRmAt"
          ] do
        result =
          Ch.query!(
            conn,
            "SELECT 1",
            [],
            Keyword.merge(query_options, headers: [{header_name, "CSV"}])
          )

        assert IO.iodata_to_binary(result.data) == "1\n"
        assert result.columns == nil
        assert result.types == nil
        assert :proplists.get_value("x-clickhouse-format", result.headers) == "CSV"
      end
    end

    test "mixed-case user-agent overrides the default", %{
      conn: conn,
      query_options: query_options
    } do
      assert %Ch.Result{rows: [["custom-agent/ABC"]]} =
               Ch.query!(
                 conn,
                 "SELECT getClientHTTPHeader('user-agent')",
                 [],
                 Keyword.merge(query_options,
                   headers: [{"User-Agent", "custom-agent/ABC"}],
                   settings: [allow_get_client_http_header: 1]
                 )
               )
    end

    test "first x-clickhouse-format header wins regardless of case", %{
      conn: conn,
      query_options: query_options
    } do
      result =
        Ch.query!(
          conn,
          "SELECT 1",
          [],
          Keyword.merge(query_options,
            headers: [
              {"X-ClickHouse-Format", "CSV"},
              {"x-clickhouse-format", "JSONEachRow"}
            ]
          )
        )

      assert IO.iodata_to_binary(result.data) == "1\n"
      assert :proplists.get_value("x-clickhouse-format", result.headers) == "CSV"
    end

    test "handles ClickHouse 100 Continue response", %{
      conn: conn,
      query_options: query_options
    } do
      opts = Keyword.merge(query_options, headers: [{"expect", "100-continue"}])

      assert {:ok, %Ch.Result{rows: [[1]], headers: headers_continue}} =
               Ch.query(conn, "SELECT 1", [], opts)

      assert {:ok, %Ch.Result{rows: [[1]], headers: headers_normal}} =
               Ch.query(conn, "SELECT 1", [], query_options)

      assert :proplists.get_keys(headers_continue) == :proplists.get_keys(headers_normal)
    end

    test "connection works after failure in execute", %{conn: conn, query_options: query_options} do
      assert {:error, %Ch.Error{}} = Ch.query(conn, "wat", [], query_options)
      assert [[42]] = Ch.query!(conn, "SELECT 42", [], query_options).rows
    end

    test "async test", %{conn: conn, query_options: query_options} do
      self_pid = self()

      Enum.each(1..10, fn _ ->
        spawn_link(fn ->
          send(self_pid, Ch.query!(conn, "SELECT sleep(0.05)", [], query_options).rows)
        end)
      end)

      assert [[42]] = Ch.query!(conn, "SELECT 42", [], query_options).rows

      Enum.each(1..10, fn _ ->
        assert_receive [[0]], :timer.seconds(1)
      end)
    end

    test "query struct interpolates to statement" do
      assert "#{%Ch.Query{statement: "SELECT 1"}}" == "SELECT 1"
    end
  end

  test "query before and after idle ping", %{query_options: query_options} do
    opts = [backoff_type: :stop, idle_interval: 1]
    {:ok, pid} = Ch.start_link(opts)
    assert {:ok, _} = Ch.query(pid, "SELECT 42", [], query_options)
    :timer.sleep(20)
    assert {:ok, _} = Ch.query(pid, "SELECT 42", [], query_options)
    :timer.sleep(20)
    assert {:ok, _} = Ch.query(pid, "SELECT 42", [], query_options)
  end

  defp create_insert_table(conn, query_options) do
    table = "query_insert_detection_#{System.unique_integer([:positive])}"
    Ch.query!(conn, "CREATE TABLE #{table} (x UInt8) ENGINE = Memory", [], query_options)
    on_exit(fn -> Ch.Test.query("DROP TABLE #{table}") end)
    table
  end
end
