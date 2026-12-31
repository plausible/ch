defmodule Ch.QueryTest do
  use ExUnit.Case, async: true

  # adapted from https://github.com/elixir-ecto/postgrex/blob/master/test/query_test.exs
  describe "query" do
    setup do
      {:ok, conn: start_supervised!({Ch, database: Ch.Test.database()})}
    end

    test "iodata", %{conn: conn} do
      assert [[123]] =
               Ch.query!(conn, ["S", ?E, ["LEC" | "T"], " ", ~c"123"]).rows
    end

    test "decode basic types", %{conn: conn} do
      assert [[nil]] = Ch.query!(conn, "SELECT NULL").rows
      assert [[true, false]] = Ch.query!(conn, "SELECT true, false").rows
      assert [["e"]] = Ch.query!(conn, "SELECT 'e'::char").rows
      assert [["ẽ"]] = Ch.query!(conn, "SELECT 'ẽ'::char").rows
      assert [[42]] = Ch.query!(conn, "SELECT 42").rows
      assert [[42.0]] = Ch.query!(conn, "SELECT 42::float").rows
      assert [[42.0]] = Ch.query!(conn, "SELECT 42.0").rows
      # TODO [[:NaN]] ?
      assert [[nil]] = Ch.query!(conn, "SELECT 'NaN'::float").rows
      # TODO [[:int]] ?
      assert [[nil]] = Ch.query!(conn, "SELECT 'inf'::float").rows
      # TODO [[:"-inf"]] ?
      assert [[nil]] = Ch.query!(conn, "SELECT '-inf'::float").rows
      assert [["ẽric"]] = Ch.query!(conn, "SELECT 'ẽric'").rows
      assert [["ẽric"]] = Ch.query!(conn, "SELECT 'ẽric'::varchar").rows
      # TODO
      # assert [[<<1, 2, 3>>]] = Ch.query!(conn, "SELECT '\\001\\002\\003'::bytea").rows
    end

    test "decode numeric", %{conn: conn} do
      assert [[Decimal.new("42.0000000000")]] ==
               Ch.query!(conn, "SELECT 42::numeric(10,10)").rows
    end

    @tag skip: true
    test "decode json/jsonb", %{conn: conn} do
      assert_raise ArgumentError, "Object('json') type is not supported", fn ->
        assert [[%{"foo" => 42}]] ==
                 Ch.query!(conn, "SELECT '{\"foo\": 42}'::json").rows
      end
    end

    test "decode uuid", %{conn: conn} do
      uuid = <<160, 238, 188, 153, 156, 11, 78, 248, 187, 109, 107, 185, 189, 56, 10, 17>>

      assert [[^uuid]] =
               Ch.query!(
                 conn,
                 "SELECT 'a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11'::UUID"
               ).rows
    end

    test "result types distinguish UUIDs from fixed strings", %{
      conn: conn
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
             } = Ch.query!(conn, sql)
    end

    # https://clickhouse.com/docs/sql-reference/data-types/time
    @tag :time
    test "decode time", %{conn: conn} do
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
                 %{},
                 settings: settings
               ).rows ==
                 [[expected]]

        assert Ch.query!(
                 conn,
                 "SELECT {time:Time}",
                 %{"time" => expected},
                 settings: settings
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
                       %{},
                       settings: settings
                     )
                   end

      assert_raise ArgumentError,
                   "ClickHouse Time value 3599999.0 (seconds) is out of Elixir's Time range (00:00:00.000000 - 23:59:59.999999)",
                   fn ->
                     Ch.query!(
                       conn,
                       "SELECT '999:59:59'::time",
                       %{},
                       settings: settings
                     )
                   end

      assert_raise ArgumentError,
                   "ClickHouse Time value -3599999.0 (seconds) is out of Elixir's Time range (00:00:00.000000 - 23:59:59.999999)",
                   fn ->
                     Ch.query!(
                       conn,
                       "SELECT '-999:59:59'::time",
                       %{},
                       settings: settings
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
          settings: settings
        )
      end
    end

    # https://clickhouse.com/docs/sql-reference/data-types/time64
    @tag :time
    test "decode time64", %{conn: conn} do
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
                 %{},
                 settings: settings
               ).rows ==
                 [[expected]]

        assert Ch.query!(
                 conn,
                 "SELECT {time:time64(#{precision})}",
                 %{"time" => expected},
                 settings: settings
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
                       %{},
                       settings: settings
                     )
                   end

      assert_raise ArgumentError,
                   "ClickHouse Time value 3599999.999999 (seconds) is out of Elixir's Time range (00:00:00.000000 - 23:59:59.999999)",
                   fn ->
                     Ch.query!(
                       conn,
                       "SELECT '999:59:59.999999999'::time64(6)",
                       %{},
                       settings: settings
                     )
                   end

      assert_raise ArgumentError,
                   "ClickHouse Time value -3599999.999999 (seconds) is out of Elixir's Time range (00:00:00.000000 - 23:59:59.999999)",
                   fn ->
                     Ch.query!(
                       conn,
                       "SELECT '-999:59:59.999999999'::time64(6)",
                       %{},
                       settings: settings
                     )
                   end
    end

    test "decode arrays", %{conn: conn} do
      assert [[[]]] = Ch.query!(conn, "SELECT []").rows
      assert [[[1]]] = Ch.query!(conn, "SELECT [1]").rows
      assert [[[1, 2]]] = Ch.query!(conn, "SELECT [1,2]").rows
      assert [[[[0], [1]]]] = Ch.query!(conn, "SELECT [[0],[1]]").rows
      assert [[[[0]]]] = Ch.query!(conn, "SELECT [[0]]").rows
    end

    test "decode tuples", %{conn: conn} do
      assert [[{"Hello", 123}]] = Ch.query!(conn, "select ('Hello', 123)").rows

      assert [[{"Hello", 123}]] =
               Ch.query!(conn, "select ('Hello' as a, 123 as b)").rows

      assert [[{"Hello", 123}]] =
               Ch.query!(conn, "select ('Hello' as a_, 123 as b)").rows

      # TODO
      # assert [[{"Hello", 123}]] = Ch.query!(conn, "select ('Hello' as a$, 123 as b)").rows
    end

    test "decode network types", %{conn: conn} do
      assert [[{127, 0, 0, 1} = ipv4]] =
               Ch.query!(conn, "SELECT '127.0.0.1'::inet4").rows

      assert :inet.ntoa(ipv4) == ~c"127.0.0.1"

      assert [[{0, 0, 0, 0, 0, 0, 0, 1} = ipv6]] =
               Ch.query!(conn, "SELECT '::1'::inet6").rows

      assert :inet.ntoa(ipv6) == ~c"::1"

      assert [[ipv6]] =
               Ch.query!(conn, "SELECT '2001:44c8:129:2632:33:0:252:2'::inet6").rows

      assert :inet.ntoa(ipv6) == ~c"2001:44c8:129:2632:33:0:252:2"
    end

    test "decoded binaries copy behaviour", %{conn: conn} do
      text = "hello world"
      assert [[bin]] = Ch.query!(conn, "SELECT {$0:String}", %{"$0" => text}).rows
      assert :binary.referenced_byte_size(bin) == :binary.referenced_byte_size("hello world")

      # For OTP 20+ refc binaries up to 64 bytes might be copied during a GC
      text = String.duplicate("hello world", 6)
      assert [[bin]] = Ch.query!(conn, "SELECT {$0:String}", %{"$0" => text}).rows
      assert :binary.referenced_byte_size(bin) == byte_size(text)
    end

    test "encode basic types", %{conn: conn} do
      # TODO
      # assert [[nil, nil]] = query("SELECT $1::text, $2::int", [nil, nil])
      assert [[true, false]] =
               Ch.query!(conn, "SELECT {$0:bool}, {$1:Bool}", %{"$0" => true, "$1" => false}).rows

      assert [["ẽ"]] = Ch.query!(conn, "SELECT {$0:char}", %{"$0" => "ẽ"}).rows
      assert [[42]] = Ch.query!(conn, "SELECT {$0:int}", %{"$0" => 42}).rows

      assert [[42.0, 43.0]] =
               Ch.query!(conn, "SELECT {$0:float}, {$1:float}", %{"$0" => 42, "$1" => 43.0}).rows

      assert [[nil, nil]] =
               Ch.query!(conn, "SELECT {$0:float}, {$1:float}", %{"$0" => "NaN", "$1" => "nan"}).rows

      assert [[nil]] = Ch.query!(conn, "SELECT {$0:float}", %{"$0" => "inf"}).rows
      assert [[nil]] = Ch.query!(conn, "SELECT {$0:float}", %{"$0" => "-inf"}).rows
      assert [["ẽric"]] = Ch.query!(conn, "SELECT {$0:varchar}", %{"$0" => "ẽric"}).rows

      assert [[<<1, 2, 3>>]] =
               Ch.query!(conn, "SELECT {$0:bytea}", %{"$0" => <<1, 2, 3>>}).rows
    end

    test "encode numeric", %{conn: conn} do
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
        assert [[dec]] == Ch.query!(conn, "SELECT {$0:#{type}}", %{"$0" => dec}).rows
      end)
    end

    test "encode integers and floats as numeric", %{conn: conn} do
      dec = Decimal.new(1)
      assert [[dec]] == Ch.query!(conn, "SELECT {$0:numeric(1,0)}", %{"$0" => 1}).rows

      dec = Decimal.from_float(1.0)
      assert [[dec]] == Ch.query!(conn, "SELECT {$0:numeric(2,1)}", %{"$0" => 1.0}).rows
    end

    @tag skip: true
    test "encode json/jsonb", %{conn: conn} do
      json = %{"foo" => 42}
      assert [[json]] == Ch.query!(conn, "SELECT {$0::json}", %{"$0" => json}).rows
    end

    test "encode uuid", %{conn: conn} do
      # TODO
      uuid = <<0, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14, 15>>
      uuid_hex = "00010203-0405-0607-0809-0a0b0c0d0e0f"
      assert [[^uuid]] = Ch.query!(conn, "SELECT {$0:UUID}", %{"$0" => uuid_hex}).rows
    end

    test "encode arrays", %{conn: conn} do
      assert [[[]]] = Ch.query!(conn, "SELECT {$0:Array(integer)}", %{"$0" => []}).rows
      assert [[[1]]] = Ch.query!(conn, "SELECT {$0:Array(integer)}", %{"$0" => [1]}).rows

      assert [[[1, 2]]] =
               Ch.query!(conn, "SELECT {$0:Array(integer)}", %{"$0" => [1, 2]}).rows

      assert [[["1"]]] = Ch.query!(conn, "SELECT {$0:Array(String)}", %{"$0" => ["1"]}).rows
      assert [[[true]]] = Ch.query!(conn, "SELECT {$0:Array(Bool)}", %{"$0" => [true]}).rows

      assert [[[~D[2023-01-01]]]] =
               Ch.query!(conn, "SELECT {$0:Array(Date)}", %{"$0" => [~D[2023-01-01]]}).rows

      assert [[[Ch.Test.to_clickhouse_naive(conn, ~N[2023-01-01 12:00:00])]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:Array(DateTime)}",
                 %{"$0" => [~N[2023-01-01 12:00:00]]}
               ).rows

      assert [[[~U[2023-01-01 12:00:00Z]]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:Array(DateTime('UTC'))}",
                 %{"$0" => [~N[2023-01-01 12:00:00]]}
               ).rows

      assert [[[~N[2023-01-01 12:00:00]]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:Array(DateTime)}",
                 %{"$0" => [~U[2023-01-01 12:00:00Z]]}
               ).rows

      assert [[[~U[2023-01-01 12:00:00Z]]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:Array(DateTime('UTC'))}",
                 %{"$0" => [~U[2023-01-01 12:00:00Z]]}
               ).rows

      assert [[[[0], [1]]]] =
               Ch.query!(conn, "SELECT {$0:Array(Array(integer))}", %{"$0" => [[0], [1]]}).rows

      assert [[[[0]]]] =
               Ch.query!(conn, "SELECT {$0:Array(Array(integer))}", %{"$0" => [[0]]}).rows

      # assert [[[1, nil, 3]]] = Ch.query!(conn, "SELECT {$0:Array(integer)}", %{"$0" => [1, nil, 3]}).rows
    end

    test "encode datetimes close to unix epoch", %{conn: conn} do
      assert [[~U[1970-01-01 00:00:00Z]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:DateTime('UTC')}",
                 %{"$0" => ~U[1970-01-01 00:00:00Z]}
               ).rows

      assert [[~U[1970-01-01 00:00:00.001Z]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:DateTime64(3, 'UTC')}",
                 %{"$0" => ~U[1970-01-01 00:00:00.001Z]}
               ).rows

      assert [[~U[1969-12-31 23:59:59Z]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:DateTime64(0, 'UTC')}",
                 %{"$0" => ~U[1969-12-31 23:59:59Z]}
               ).rows

      # This is currently blocked on https://github.com/ClickHouse/ClickHouse/issues/96745
      # assert [[~U[1969-12-31 23:59:59.500Z]]] ==
      #          Ch.query!(
      #            conn,
      #            "SELECT {$0:DateTime64(3, 'UTC')}",
      #            %{"$0" => ~U[1969-12-31 23:59:59.500Z]}
      #          ).rows

      assert [[~U[1969-12-31 23:59:58.500Z]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:DateTime64(3, 'UTC')}",
                 %{"$0" => ~U[1969-12-31 23:59:58.500Z]}
               ).rows

      # 1000 to 9999 seconds after the epoch: a four-digit integer part would be read as a year
      for dt <- [~U[1970-01-01 00:16:40.000000Z], ~U[1970-01-01 00:26:40.123456Z]] do
        assert [[^dt]] =
                 Ch.query!(conn, "SELECT {$0:DateTime64(6, 'UTC')}", %{"$0" => dt}).rows

        assert [[[^dt]]] =
                 Ch.query!(conn, "SELECT {$0:Array(DateTime64(6, 'UTC'))}", %{"$0" => [dt]}).rows
      end

      assert [[~U[1969-12-31 21:13:20.000Z]]] ==
               Ch.query!(
                 conn,
                 "SELECT {$0:DateTime64(3, 'UTC')}",
                 %{"$0" => ~U[1969-12-31 21:13:20.000Z]}
               ).rows
    end

    test "encode network types", %{conn: conn} do
      # TODO, or wrap in custom struct like in postgrex
      # assert [["127.0.0.1/32"]] =
      #          Ch.query!(conn, "SELECT {$0:inet4}::text", %{"$0" => {127, 0, 0, 1}}).rows

      assert [[{127, 0, 0, 1}]] =
               Ch.query!(conn, "SELECT {$0:text}::inet4", %{"$0" => "127.0.0.1"}).rows

      assert [[{0, 0, 0, 0, 0, 0, 0, 1}]] =
               Ch.query!(conn, "SELECT {$0:text}::inet6", %{"$0" => "::1"}).rows
    end

    test "result struct", %{conn: conn} do
      assert {:ok, res} = Ch.query(conn, "SELECT 123 AS a, 456 AS b")
      assert %Ch.Result{} = res
      assert res.columns == ["a", "b"]
      assert res.num_rows == 1
    end

    test "empty result struct", %{conn: conn} do
      assert %Ch.Result{} =
               res = Ch.query!(conn, "select number, 'a' as b from numbers(0)")

      assert res.columns == ["number", "b"]
      assert res.types == ["UInt64", "String"]
      assert res.rows == []
      assert res.num_rows == 0
    end

    test "result types require a decoded RowBinary header", %{
      conn: conn
    } do
      assert %Ch.Result{types: nil, data: data} =
               Ch.query!(conn, "SELECT 1", %{}, format: "RowBinary")

      assert Ch.RowBinary.decode_rows(IO.iodata_to_binary(data), ["UInt8"]) == [[1]]

      assert %Ch.Result{types: nil} =
               Ch.query!(conn, "SELECT 1", %{}, decode: false)
    end

    test "error struct", %{conn: conn} do
      assert {:error, %Ch.Error{}} = Ch.query(conn, "SELECT 123 + 'a'")
    end

    test "ClickHouse error code and query ID", %{conn: conn} do
      query_id = "ch-error-test-#{System.unique_integer([:positive])}"
      options = [settings: [query_id: query_id]]

      assert {:error, %Ch.Error{code: 62} = error} = Ch.query(conn, "wat", %{}, options)
      assert Ch.Error.query_id(error) == query_id
    end

    test "mixed-case x-clickhouse-format overrides the default", %{
      conn: conn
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
            %{},
            headers: [{header_name, "CSV"}]
          )

        assert IO.iodata_to_binary(result.data) == "1\n"
        assert result.columns == nil
        assert result.types == nil
        assert :proplists.get_value("x-clickhouse-format", result.headers) == "CSV"
      end
    end

    test "mixed-case user-agent overrides the default", %{
      conn: conn
    } do
      assert %Ch.Result{rows: [["custom-agent/ABC"]]} =
               Ch.query!(
                 conn,
                 "SELECT getClientHTTPHeader('user-agent')",
                 %{},
                 headers: [{"User-Agent", "custom-agent/ABC"}],
                 settings: [allow_get_client_http_header: 1]
               )
    end

    test "first x-clickhouse-format header wins regardless of case", %{
      conn: conn
    } do
      result =
        Ch.query!(
          conn,
          "SELECT 1",
          %{},
          headers: [
            {"X-ClickHouse-Format", "CSV"},
            {"x-clickhouse-format", "JSONEachRow"}
          ]
        )

      assert IO.iodata_to_binary(result.data) == "1\n"
      assert :proplists.get_value("x-clickhouse-format", result.headers) == "CSV"
    end

    @tag capture_log: true
    test "handles ClickHouse 100 Continue response", %{
      conn: conn
    } do
      opts = [headers: [{"expect", "100-continue"}]]

      assert {:ok, %Ch.Result{rows: [[1]], headers: headers_continue}} =
               Ch.query(conn, "SELECT 1", %{}, opts)

      assert {:ok, %Ch.Result{rows: [[1]], headers: headers_normal}} =
               Ch.query(conn, "SELECT 1")

      assert :proplists.get_keys(headers_continue) == :proplists.get_keys(headers_normal)
    end

    test "connection works after failure in execute", %{conn: conn} do
      assert {:error, %Ch.Error{}} = Ch.query(conn, "wat")
      assert [[42]] = Ch.query!(conn, "SELECT 42").rows
    end

    test "async test", %{conn: conn} do
      self_pid = self()

      Enum.each(1..10, fn _ ->
        spawn_link(fn ->
          send(self_pid, Ch.query!(conn, "SELECT sleep(0.05)").rows)
        end)
      end)

      assert [[42]] = Ch.query!(conn, "SELECT 42").rows

      Enum.each(1..10, fn _ ->
        assert_receive [[0]], :timer.seconds(1)
      end)
    end
  end

  test "query before and after idle expiry" do
    opts = [worker_idle_timeout: 1]
    {:ok, pid} = Ch.start_link(opts)
    assert {:ok, _} = Ch.query(pid, "SELECT 42")
    :timer.sleep(20)
    assert {:ok, _} = Ch.query(pid, "SELECT 42")
    :timer.sleep(20)
    assert {:ok, _} = Ch.query(pid, "SELECT 42")
  end
end
