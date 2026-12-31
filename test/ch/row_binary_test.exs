defmodule Ch.RowBinaryTest do
  use ExUnit.Case, async: true
  use ExUnitProperties
  doctest Ch.RowBinary, import: true
  import Ch.RowBinary
  import Bitwise

  defp encode_to_binary(type, value) do
    type |> encode(value) |> IO.iodata_to_binary()
  end

  test "encode -> decode" do
    spec = [
      {:string, ""},
      {:string, "a"},
      {:string, String.duplicate("a", 500)},
      {:string, String.duplicate("a", 15000)},
      {{:fixed_string, 2}, <<0, 0>>},
      {{:fixed_string, 2}, "a" <> <<0>>},
      {{:fixed_string, 2}, "aa"},
      {:u8, 0},
      {:u8, 0xFF},
      {:u16, 0},
      {:u16, 0xFFFF},
      {:u32, 0},
      {:u32, 0xFFFFFFFF},
      {:u64, 0},
      {:u64, 0xFFFFFFFFFFFFFFFF},
      {:u128, 0},
      {:u128, 0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF},
      {:u256, 0},
      {:u256, 0xFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF},
      {:i8, -0x80},
      {:i8, 0},
      {:i8, 0x7F},
      {:i16, -0x8000},
      {:i16, 0},
      {:i16, 0x7FFF},
      {:i32, -0x80000000},
      {:i32, 0},
      {:i32, 0x7FFFFFFF},
      {:i64, -0x800000000000000},
      {:i64, 0},
      {:i64, 0x7FFFFFFFFFFFFFFF},
      {:i128, -0x800000000000000000000000000000},
      {:i128, 0},
      {:i128, 0x7FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF},
      {:i256, -0x800000000000000000000000000000000000000000000000000000000000},
      {:i256, 0},
      {:i256, 0x7FFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFFF},
      {:f32, 1.2345678806304932},
      {:f64, 1.234567898762738492830000503040030202020433},
      {:date, ~D[2022-01-01]},
      {:date, ~D[2042-01-01]},
      {:date, ~D[1970-01-01]},
      {:date32, ~D[1960-01-01]},
      {:date32, ~D[2100-01-01]},
      {:datetime, ~N[1970-01-01 00:00:00]},
      {:datetime, ~N[2022-01-01 00:00:00]},
      {:datetime, ~N[2042-01-01 00:00:00]},
      {{:array, :string}, []},
      {{:array, :string},
       [
         "",
         "a",
         String.duplicate("a", 500),
         String.duplicate("a", 15000)
       ]},
      {{:array, :u8}, [0, 0xFF]},
      {{:array, :u16}, [0, 0xFFFF]},
      {{:array, :u32}, [0, 0xFFFFFFFF]},
      {{:array, :u64}, [0, 0xFFFFFFFFFFFFFFFF]},
      {{:array, :i8}, [-0x80, 0, 0x7F]},
      {{:array, :i16}, [-0x8000, 0, 0x7FFF]},
      {{:array, :i32}, [-0x80000000, 0, 0x7FFFFFFF]},
      {{:array, :i64}, [-0x800000000000000, 0, 0x7FFFFFFFFFFFFFFF]},
      {{:array, :f32}, [-1.2345678806304932, 0, 1.2345678806304932]},
      {{:array, :f64},
       [
         -1.234567898762738492830000503040030202020433,
         0,
         1.234567898762738492830000503040030202020433
       ]},
      {{:array, :date}, [~D[2022-01-01], ~D[2042-01-01], ~D[1970-01-01]]},
      {{:array, :datetime},
       [~N[1970-01-01 12:23:34], ~N[2022-01-01 22:12:59], ~N[2042-01-01 04:23:01]]},
      {{:array, {:array, :string}}, [["a"], [], ["a", "b"]]},
      {{:nullable, :string}, nil},
      {{:nullable, :string}, "string"},
      {:point, {10, 10}},
      {:point, {10.5, 11}},
      {{:map, :string, :string}, %{"a" => "b", "c" => "d"}}
    ]

    num_cols = length(spec)
    {types, row} = Enum.unzip(spec)

    encoded = [
      num_cols,
      Enum.map(1..num_cols, fn col -> encode(:string, "col#{col}") end),
      Enum.map(types, fn type -> encode(:string, Ch.Types.encode(type)) end),
      encode_row(row, types)
    ]

    [decoded_row] = decode_rows(IO.iodata_to_binary(encoded))

    for {original, decoded} <- Enum.zip(row, decoded_row) do
      assert original == decoded
    end
  end

  describe "encode/2" do
    test "datetime accepts UInt32 Unix timestamp boundaries" do
      assert encode(:datetime, ~N[1970-01-01 00:00:00]) == <<0::32-little>>
      assert encode(:datetime, ~U[1970-01-01 00:00:00Z]) == <<0::32-little>>

      assert encode(:datetime, ~N[2106-02-07 06:28:15]) == <<0xFFFFFFFF::32-little>>
      assert encode(:datetime, ~U[2106-02-07 06:28:15Z]) == <<0xFFFFFFFF::32-little>>
    end

    test "datetime rejects values before the Unix epoch" do
      assert_raise ArgumentError,
                   "cannot encode 1969-12-31 23:59:59 as DateTime since it's before Unix epoch",
                   fn -> encode(:datetime, ~N[1969-12-31 23:59:59]) end

      assert_raise ArgumentError,
                   "cannot encode 1969-12-31 23:59:59Z as DateTime since it's before Unix epoch",
                   fn -> encode(:datetime, ~U[1969-12-31 23:59:59Z]) end
    end

    test "datetime rejects values after the maximum Unix timestamp" do
      assert_raise ArgumentError,
                   "cannot encode 2106-02-07 06:28:16 as DateTime since it's after the maximum Unix timestamp",
                   fn -> encode(:datetime, ~N[2106-02-07 06:28:16]) end

      assert_raise ArgumentError,
                   "cannot encode 2106-02-07 06:28:16Z as DateTime since it's after the maximum Unix timestamp",
                   fn -> encode(:datetime, ~U[2106-02-07 06:28:16Z]) end
    end

    test "decimal" do
      type = {:decimal32, _scale = 4}
      assert encode(type, Decimal.new("2")) == <<20000::32-little>>
      assert encode(type, Decimal.new("2.66")) == <<26600::32-little>>
      assert encode(type, Decimal.new("2.6666")) == <<26666::32-little>>
      assert encode(type, Decimal.new("2.66666")) == <<26667::32-little>>
    end

    test "decimal accepts storage boundaries" do
      for size <- [32, 64, 128, 256] do
        type = {:"decimal#{size}", _scale = 0}
        # Smallest and largest signed integers representable by this decimal's storage width.
        min = -(1 <<< (size - 1))
        max = (1 <<< (size - 1)) - 1

        assert encode(type, Decimal.new(min)) == <<min::size(size)-little-signed>>
        assert encode(type, Decimal.new(max)) == <<max::size(size)-little-signed>>
      end
    end

    test "decimal rejects values outside storage boundaries" do
      for size <- [32, 64, 128, 256] do
        type = {:"decimal#{size}", _scale = 0}
        # Smallest and largest signed integers representable by this decimal's storage width.
        min = -(1 <<< (size - 1))
        max = (1 <<< (size - 1)) - 1

        assert_raise ArgumentError, fn -> encode(type, Decimal.new(min - 1)) end
        assert_raise ArgumentError, fn -> encode(type, Decimal.new(max + 1)) end
      end

      assert_raise ArgumentError, fn ->
        encode({:decimal32, 1}, Decimal.new("214748364.75"))
      end

      assert_raise ArgumentError, fn -> encode({:decimal, 9, 0}, Decimal.new("4294967296")) end
    end

    test "uuid" do
      uuid = <<210, 189, 94, 201, 253, 197, 165, 63, 50, 181, 232, 82, 246, 58, 95, 9>>

      assert encode(:uuid, uuid) ==
               <<63, 165, 197, 253, 201, 94, 189, 210, 9, 95, 58, 246, 82, 232, 181, 50>>

      hex = "d2bd5ec9-fdc5-a53f-32b5-e852f63a5f09"
      assert encode(:uuid, hex) == encode(:uuid, uuid)
    end

    for {type, name, size, max} <- [{:ipv4, "IPv4", 4, 255}, {:ipv6, "IPv6", 8, 65_535}] do
      test "#{name} rejects invalid components in every position before returning iodata" do
        type = unquote(type)
        name = unquote(name)
        address = List.duplicate(0, unquote(size)) |> List.to_tuple()

        for position <- 0..(unquote(size) - 1),
            invalid <- [-1, unquote(max) + 1, 1.0, 1.5, "1", :invalid, nil] do
          invalid_address = put_elem(address, position, invalid)
          message = "invalid #{name} address: #{inspect(invalid_address)}"

          assert_raise ArgumentError, message, fn -> encode(type, invalid_address) end
          assert_raise ArgumentError, message, fn -> encode_row([invalid_address], [name]) end
          assert_raise ArgumentError, message, fn -> encode_rows([[invalid_address]], [name]) end
        end
      end

      test "#{name} rejects malformed tuple lengths" do
        for size <- [0, 1, unquote(size) - 1, unquote(size) + 1] do
          address = List.duplicate(0, size) |> List.to_tuple()

          assert_raise ArgumentError,
                       "invalid #{unquote(name)} address: #{inspect(address)}",
                       fn ->
                         encode_rows([[address]], [unquote(name)])
                       end
        end
      end

      test "#{name} preserves component boundaries and nil defaults" do
        min = List.duplicate(0, unquote(size)) |> List.to_tuple()
        max = List.duplicate(unquote(max), unquote(size)) |> List.to_tuple()
        rows = [[min], [max]]
        types = [unquote(name)]

        assert rows |> encode_rows(types) |> IO.iodata_to_binary() |> decode_rows(types) == rows
        assert encode_to_binary(unquote(type), nil) == encode_to_binary(unquote(type), min)

        for position <- 0..(unquote(size) - 1), value <- [0, unquote(max)] do
          address = put_elem(min, position, value)
          assert decode_rows(encode_to_binary(unquote(type), address), types) == [[address]]
        end
      end

      test "#{name} preserves nested values and rejects nested invalid addresses" do
        name = unquote(name)
        min = List.duplicate(0, unquote(size)) |> List.to_tuple()
        max = List.duplicate(unquote(max), unquote(size)) |> List.to_tuple()
        invalid = put_elem(min, unquote(size) - 1, unquote(max) + 1)

        cases = [
          {"Array(#{name})", [min, max], [min, invalid]},
          {"Array(Nullable(#{name}))", [min, nil, max], [nil, invalid]},
          {"Tuple(#{name})", {max}, {invalid}},
          {"Map(String, #{name})", %{"ip" => max}, %{"ip" => invalid}},
          {"LowCardinality(#{name})", max, invalid},
          {"SimpleAggregateFunction(any, #{name})", max, invalid}
        ]

        for {type, value, invalid_value} <- cases do
          encoded = encode_rows([[value]], [type]) |> IO.iodata_to_binary()
          assert decode_rows(encoded, [type]) == [[value]]

          assert_raise ArgumentError, "invalid #{name} address: #{inspect(invalid)}", fn ->
            encode_rows([[invalid_value]], [type])
          end
        end
      end
    end

    test "IPv6 preserves its 16-byte binary representation" do
      bytes = <<0x2001::16, 0xDB8::16, 0::16, 1::16, 0xFFFF::16, 0x8000::16, 0::16, 1::16>>
      address = {0x2001, 0xDB8, 0, 1, 0xFFFF, 0x8000, 0, 1}

      assert encode(:ipv6, bytes) == bytes
      assert encode_to_binary(:ipv6, address) == bytes

      assert decode_rows(IO.iodata_to_binary(encode_rows([[bytes]], ["IPv6"])), ["IPv6"]) ==
               [[address]]
    end

    test "IP strings and charlists cast to encodable addresses" do
      for {name, text, address} <- [
            {"IPv4", "127.0.0.1", {127, 0, 0, 1}},
            {"IPv6", "2001:db8::1", {0x2001, 0xDB8, 0, 0, 0, 0, 0, 1}}
          ],
          input <- [text, to_charlist(text)] do
        type = Ecto.ParameterizedType.init(Ch, type: name)
        assert {:ok, ^address} = Ecto.Type.cast(type, input)
        encoded = encode_rows([[address]], [name]) |> IO.iodata_to_binary()
        assert decode_rows(encoded, [name]) == [[address]]
      end
    end

    test "map" do
      assert encode({:map, :string, :string}, []) == 0
      assert encode_to_binary({:map, :string, :string}, %{}) == <<0>>

      assert encode({:map, :string, :string}, %{"hello" => "world"}) ==
               encode({:map, :string, :string}, [{"hello", "world"}])
    end

    test "variants always produce valid iodata" do
      cases = [
        {{:variant, [:string, :u8]}, 7, <<1, 7>>},
        {{:variant, [:i8]}, 7, <<0, 7>>},
        {{:variant, [:boolean]}, true, <<0, 1>>},
        {{:variant, [{:enum8, %{"one" => 1}}]}, "one", <<0, 1>>},
        {{:variant, [{:array, :u8}]}, [], <<0, 0>>},
        {{:variant, [{:map, :u8, :u8}]}, [], <<0, 0>>}
      ]

      for {type, value, expected} <- cases do
        assert encode_to_binary(type, value) == expected
      end
    end

    test "tuple with normalized nested types round-trips" do
      dt = ~U[2026-01-02 03:04:05.123Z]
      encoded = IO.iodata_to_binary(encode_rows([[{dt}]], ["Tuple(DateTime64(3, 'UTC'))"]))
      assert decode_rows(encoded, ["Tuple(DateTime64(3, 'UTC'))"]) == [[{dt}]]

      time = ~T[03:04:05.123456]
      encoded = IO.iodata_to_binary(encode_rows([[{time}]], ["Tuple(Time64(6))"]))
      assert decode_rows(encoded, ["Tuple(Time64(6))"]) == [[{time}]]
    end

    test "nil" do
      assert encode({:nullable, :string}, nil) == 1
      assert encode(:string, nil) == 0
      assert encode({:fixed_string, _size = 2}, nil) == <<0, 0>>
      assert encode(:u8, nil) == 0
      assert encode(:u16, nil) == <<0, 0>>
      assert encode(:u32, nil) == <<0, 0, 0, 0>>
      assert encode(:u64, nil) == <<0, 0, 0, 0, 0, 0, 0, 0>>
      assert encode(:i8, nil) == 0
      assert encode(:i16, nil) == <<0, 0>>
      assert encode(:i32, nil) == <<0, 0, 0, 0>>
      assert encode(:i64, nil) == <<0, 0, 0, 0, 0, 0, 0, 0>>
      assert encode(:f32, nil) == <<0, 0, 0, 0>>
      assert encode(:f64, nil) == <<0, 0, 0, 0, 0, 0, 0, 0>>
      assert encode(:boolean, nil) == 0
      assert encode({:array, :string}, nil) == 0
      assert encode(:date, nil) == <<0, 0>>
      assert encode(:date32, nil) == <<0, 0, 0, 0>>
      assert encode(:datetime, nil) == <<0, 0, 0, 0>>
      assert encode({:datetime, "Europe/Vienna"}, nil) == <<0, 0, 0, 0>>
      assert encode({:datetime64, :microsecond}, nil) == <<0, 0, 0, 0, 0, 0, 0, 0>>

      assert encode({:datetime64, :microsecond, "Europe/Vienna"}, nil) ==
               <<0, 0, 0, 0, 0, 0, 0, 0>>

      assert encode(:uuid, nil) == <<0::128>>
      assert encode({:decimal32, _scale = 4}, nil) == <<0::32>>
      assert encode({:decimal64, _scale = 4}, nil) == <<0::64>>
      assert encode({:decimal128, _scale = 4}, nil) == <<0::128>>
      assert encode({:decimal256, _scale = 4}, nil) == <<0::256>>
      assert encode(:point, nil) == <<0::128>>
      assert encode(:ring, nil) == 0
      assert encode(:polygon, nil) == 0
      assert encode(:multipolygon, nil) == 0
      assert encode({:map, :string, :string}, nil) == 0
    end
  end

  test "utf8" do
    # example from https://clickhouse.com/docs/en/sql-reference/functions/string-functions/#tovalidutf8
    value = "\x61\xF0\x80\x80\x80b"
    bin = IO.iodata_to_binary(encode(:binary, value))
    str = IO.iodata_to_binary(encode(:string, value))

    # encoding is the same since we don't want to modify the values implicitly
    assert bin == str

    # but decoding is different based on what type is provided
    assert decode_rows(str, [:string]) == [["a�b"]]
    assert decode_rows(bin, [:string]) == [["a�b"]]
    assert decode_rows(str, [:binary]) == [["\x61\xF0\x80\x80\x80b"]]
    assert decode_rows(bin, [:binary]) == [["\x61\xF0\x80\x80\x80b"]]

    path = "/some/url" <> <<0xAE>> <> "-/"
    assert decode_rows(<<byte_size(path), path::bytes>>, [:string]) == [["/some/url�-/"]]

    path = <<0xAF>> <> "/some/url" <> <<0xAE, 0xFE>> <> "-/" <> <<0xFA>>
    assert decode_rows(<<byte_size(path), path::bytes>>, [:string]) == [["�/some/url�-/�"]]

    path = "/opportunity/category/جوائز-ومسابقات"
    assert decode_rows(<<byte_size(path), path::bytes>>, [:string]) == [[path]]

    path = "/ﺝﻭﺎﺋﺯ-ﻮﻤﺳﺎﺒﻗﺎﺗ"
    assert decode_rows(<<byte_size(path), path::bytes>>, [:string]) == [[path]]
  end

  describe "decoding_types/1" do
    test "decodes supported types" do
      spec = [
        {"UInt8", :u8},
        {"UInt16", :u16},
        {"UInt32", :u32},
        {"UInt64", :u64},
        {"UInt128", :u128},
        {"UInt256", :u256},
        {"Int8", :i8},
        {"Int16", :i16},
        {"Int32", :i32},
        {"Int64", :i64},
        {"Int128", :i128},
        {"Int256", :i256},
        {"Float32", :f32},
        {"Float64", :f64},
        {"Decimal(9, 4)", {:decimal, _size = 32, _scale = 4}},
        {"Decimal(23, 11)", {:decimal, _size = 128, _scale = 11}},
        {"Bool", :boolean},
        {"String", :string},
        {"FixedString(2)", {:fixed_string, _size = 2}},
        {"FixedString(22)", {:fixed_string, _size = 22}},
        {"FixedString(222)", {:fixed_string, _size = 222}},
        {"UUID", :uuid},
        {"Date", :date},
        {"Date32", :date32},
        {"DateTime", {:datetime, nil}},
        {"DateTime('UTC')", {:datetime, "UTC"}},
        {"DateTime('Asia/Tokyo')", {:datetime, "Asia/Tokyo"}},
        {"DateTime64(6)", {:datetime64, 1_000_000, nil}},
        {"DateTime64(3, 'UTC')", {:datetime64, 1000, "UTC"}},
        {"DateTime64(9, 'Asia/Tokyo')", {:datetime64, 1_000_000_000, "Asia/Tokyo"}},
        {"Enum8('a' = 1, 'b' = 2)", {:enum8, %{1 => "a", 2 => "b"}}},
        {"Enum16('hello' = 2, 'world' = 3)", {:enum16, %{2 => "hello", 3 => "world"}}},
        {"LowCardinality(String)", :string},
        {"LowCardinality(FixedString(2))", {:fixed_string, _size = 2}},
        {"LowCardinality(Date)", :date},
        {"LowCardinality(DateTime)", {:datetime, nil}},
        {"LowCardinality(UInt64)", :u64},
        {"Array(String)", {:array, :string}},
        {"Array(Array(String))", {:array, {:array, :string}}},
        {"Array(FixedString(2))", {:array, {:fixed_string, _size = 2}}},
        {"Array(LowCardinality(String))", {:array, :string}},
        {"Array(Enum8('hello' = 2, 'world' = 3))",
         {:array, {:enum8, %{2 => "hello", 3 => "world"}}}},
        {"Array(Nothing)", {:array, :nothing}},
        {"Nullable(String)", {:nullable, :string}},
        {"Nullable(Float64)", {:nullable, :f64}},
        {"Nothing", :nothing}
      ]

      Enum.each(spec, fn {encoded, decoded} ->
        assert decoding_types([encoded]) == [decoded]
      end)
    end

    test "preserves order" do
      assert decoding_types(["UInt8", "UInt16"]) == [:u8, :u16]
    end
  end

  describe "decode_rows/1" do
    test "empty" do
      assert decode_rows(<<>>) == []
    end

    test "empty rows" do
      types = [:u8, :string]
      num_cols = length(types)

      encoded = [
        num_cols,
        Enum.map(1..num_cols, fn col -> encode(:string, "col#{col}") end),
        Enum.map(types, fn type -> encode(:string, Ch.Types.encode(type)) end)
      ]

      assert decode_rows(IO.iodata_to_binary(encoded)) == []
    end

    test "incomplete" do
      expected_message = """
      incomplete RowBinary data: ran out of bytes while decoding

      Expected to decode: [:u8]
      Remaining bytes: 0 bytes
      Partial row: [1]
      Completed rows: 0
      """

      assert_raise ArgumentError, expected_message, fn ->
        decode_rows(<<2, 1, "a", 1, "b", 5, "UInt8", 5, "UInt8", 1>>)
      end
    end

    test "nan floats" do
      payload =
        <<3, 164, 1, 114, 111, 117, 110, 100, 40, 100, 105, 118, 105, 100, 101, 40, 109, 117, 108,
          116, 105, 112, 108, 121, 40, 49, 48, 48, 44, 32, 112, 108, 117, 115, 40, 99, 111, 97,
          108, 101, 115, 99, 101, 40, 98, 111, 117, 110, 99, 101, 115, 44, 32, 48, 41, 44, 32, 99,
          111, 97, 108, 101, 115, 99, 101, 40, 100, 105, 118, 105, 100, 101, 40, 109, 117, 108,
          116, 105, 112, 108, 121, 40, 98, 111, 117, 110, 99, 101, 95, 114, 97, 116, 101, 44, 32,
          118, 105, 115, 105, 116, 115, 41, 44, 32, 49, 48, 48, 41, 44, 32, 48, 41, 41, 41, 44,
          32, 112, 108, 117, 115, 40, 99, 111, 97, 108, 101, 115, 99, 101, 40, 115, 49, 46, 118,
          105, 115, 105, 116, 115, 44, 32, 48, 41, 44, 32, 99, 111, 97, 108, 101, 115, 99, 101,
          40, 118, 105, 115, 105, 116, 115, 44, 32, 48, 41, 41, 41, 41, 100, 114, 111, 117, 110,
          100, 40, 100, 105, 118, 105, 100, 101, 40, 112, 108, 117, 115, 40, 115, 49, 46, 118,
          105, 115, 105, 116, 95, 100, 117, 114, 97, 116, 105, 111, 110, 44, 32, 109, 117, 108,
          116, 105, 112, 108, 121, 40, 118, 105, 115, 105, 116, 95, 100, 117, 114, 97, 116, 105,
          111, 110, 44, 32, 118, 105, 115, 105, 116, 115, 41, 41, 44, 32, 112, 108, 117, 115, 40,
          118, 105, 115, 105, 116, 115, 44, 32, 115, 49, 46, 118, 105, 115, 105, 116, 115, 41, 41,
          44, 32, 49, 41, 14, 115, 97, 109, 112, 108, 101, 95, 112, 101, 114, 99, 101, 110, 116,
          7, 70, 108, 111, 97, 116, 54, 52, 7, 70, 108, 111, 97, 116, 54, 52, 7, 70, 108, 111, 97,
          116, 54, 52, 0, 0, 0, 0, 0, 0, 248, 127, 0, 0, 0, 0, 0, 0, 248, 127, 0, 0, 0, 0, 0, 0,
          89, 64>>

      assert decode_rows(payload) == [[nil, nil, 100.0]]
    end
  end

  describe "decode_rows/2" do
    test "empty" do
      assert decode_rows(<<>>, [:u8, :string]) == []
    end

    test "non-empty" do
      assert decode_rows(<<1, 2>>, [:u8, :u8]) == [[1, 2]]
    end

    test "Dynamic empty array includes the array length byte" do
      encoded = encode_rows([[[]]], ["Dynamic"]) |> IO.iodata_to_binary()
      assert encoded == <<0x1E, 0x00, 0x00>>
      assert decode_rows(encoded, ["Dynamic"]) == [[[]]]
    end

    test "Dynamic empty array before another column does not consume its bytes" do
      encoded = encode_rows([[[], "x"]], ["Dynamic", "String"]) |> IO.iodata_to_binary()
      assert decode_rows(encoded, ["Dynamic", "String"]) == [[[], "x"]]
    end

    test "Dynamic truncated two-byte empty array payload reports incomplete data" do
      assert_raise ArgumentError, ~r/incomplete RowBinary data/, fn ->
        decode_rows(<<0x1E, 0x00>>, ["Dynamic"])
      end
    end

    test "rejects invalid Variant type indexes" do
      assert_raise ArgumentError, "invalid Variant type index: 2", fn ->
        decode_rows(<<2>>, ["Variant(String, UInt32)"])
      end
    end

    test "incomplete" do
      expected_message = """
      incomplete RowBinary data: ran out of bytes while decoding

      Expected to decode: [:u8]
      Remaining bytes: 0 bytes
      Partial row: [1]
      Completed rows: 0
      """

      assert_raise ArgumentError, expected_message, fn ->
        decode_rows(<<1>>, [:u8, :u8])
      end
    end
  end

  for size <- 1..10 do
    min = if size == 1, do: 0, else: 128 ** (size - 1)
    max = 128 ** size - 1

    property "encodes #{size}-byte varints as little-endian base-128 digits" do
      check all value <- integer(unquote(min)..unquote(max)) do
        [last | rest] = Integer.digits(value, 128)
        expected = Enum.reverse(Enum.map(rest, &(&1 + 128)), [last])

        assert IO.iodata_to_binary([encode(:varint, value)]) == :binary.list_to_bin(expected)
      end
    end
  end

  test "varint encoding at each byte boundary" do
    assert encode(:varint, 0) == 0
    assert encode(:varint, 127) == 127
    assert encode_to_binary(:varint, 624_485) == <<0xE5, 0x8E, 0x26>>

    for size <- 1..10 do
      limit = 1 <<< (7 * size)

      assert IO.iodata_to_binary([encode(:varint, limit - 1)]) ==
               :binary.copy(<<0xFF>>, size - 1) <> <<0x7F>>

      assert encode_to_binary(:varint, limit) == :binary.copy(<<0x80>>, size) <> <<1>>
    end
  end

  describe "schemas whose rows take no bytes" do
    import Ch.Test, only: [bounded: 1]

    test "decode_rows/2 rejects data with no types" do
      expected_message = """
      cannot decode 1 bytes of RowBinary data with a schema whose rows take no bytes

      Schema: []

      Pass the types of the columns in the response, for example `types: ["UInt8"]`.
      """

      assert {:raised, %ArgumentError{message: ^expected_message}} =
               bounded(fn -> decode_rows(<<1>>, []) end)
    end

    test "decode_rows/2 rejects data with only columns that read no bytes" do
      for types <- [
            ["Nothing"],
            ["Tuple()"],
            ["FixedString(0)"],
            ["Nothing", "Tuple(Nothing, Tuple(), FixedString(0))"]
          ] do
        assert {:raised, %ArgumentError{message: message}} =
                 bounded(fn -> decode_rows(<<1, 2>>, types) end)

        assert message =~ "cannot decode 2 bytes of RowBinary data"
      end
    end

    test "decode_rows/2 returns no rows for empty data" do
      for types <- [[], ["Nothing"], ["Tuple()"], ["FixedString(0)"]] do
        assert bounded(fn -> decode_rows(<<>>, types) end) == {:returned, []}
      end
    end

    test "decode_rows/2 still decodes zero-width columns next to other columns" do
      assert decode_rows(<<1, 2>>, ["Nothing", "UInt8"]) == [[nil, 1], [nil, 2]]
      assert decode_rows(<<1, 2>>, ["Tuple()", "UInt8"]) == [[{}, 1], [{}, 2]]
      assert decode_rows(<<1, 2>>, ["Tuple(Nothing, UInt8)"]) == [[{nil, 1}], [{nil, 2}]]
      assert decode_rows(<<1, 2>>, ["FixedString(0)", "UInt8"]) == [["", 1], ["", 2]]
    end

    test "decode_rows/1 rejects data after a header without columns" do
      assert {:raised, %ArgumentError{message: message}} =
               bounded(fn -> decode_rows(<<0, 1>>) end)

      assert message =~ "cannot decode 1 bytes of RowBinary data"
    end

    test "decode_rows_continue/3 rejects data with no types" do
      assert {:raised, %ArgumentError{message: message}} =
               bounded(fn -> decode_rows_continue(<<1>>, decoding_types([]), nil) end)

      assert message =~ "cannot decode 1 bytes of RowBinary data"

      for types <- [["Tuple()"], ["FixedString(0)"]] do
        assert {:raised, %ArgumentError{}} =
                 bounded(fn -> decode_rows_continue(<<1>>, decoding_types(types), nil) end)
      end
    end

    test "decode_rows_continue/3 does not make up a row from an empty chunk" do
      for types <- [[], ["Nothing"], ["Tuple()"], ["FixedString(0)"]] do
        assert bounded(fn -> decode_rows_continue(<<>>, decoding_types(types), nil) end) ==
                 {:returned, {[], <<>>, nil}}
      end
    end
  end

  # TODO maybe use stream_data?
  describe "invalid arguments" do
    # https://github.com/plausible/ch/issues/166
    test "for varint" do
      assert_raise ArgumentError, "invalid varint: -1", fn -> encode(:varint, -1) end
    end

    test "for UInt8" do
      assert_raise ArgumentError, "invalid UInt8: 256", fn -> encode(:u8, 256) end
      assert_raise ArgumentError, "invalid UInt8: -1", fn -> encode(:u8, -1) end

      # Use a dynamic call to test values outside the encoder's inferred types.
      assert_raise ArgumentError, "invalid UInt8: \"a\"", fn -> apply(&encode/2, [:u8, "a"]) end
    end

    test "for Int8" do
      assert_raise ArgumentError, "invalid Int8: 128", fn -> encode(:i8, 128) end
      assert_raise ArgumentError, "invalid Int8: -129", fn -> encode(:i8, -129) end
      assert_raise ArgumentError, "invalid Int8: \"a\"", fn -> apply(&encode/2, [:i8, "a"]) end
    end
  end

  describe "decode_header/1" do
    test "byte-by-byte" do
      header =
        IO.iodata_to_binary([
          encode(:varint, 3),
          [encode(:string, "col1"), encode(:string, "col2"), encode(:string, "col3")],
          [encode(:string, "UInt8"), encode(:string, "String"), encode(:string, "UInt64")]
        ])

      rows =
        IO.iodata_to_binary([
          [encode(:u8, 1), encode(:string, "a"), encode(:u64, 100)],
          [encode(:u8, 2), encode(:string, "b"), encode(:u64, 101)]
        ])

      for take <- 0..(byte_size(header) - 1) do
        chunk = String.slice(header, 0, take)
        assert decode_header(chunk) == :more
      end

      assert {:ok, ["col1", "col2", "col3"], types = ["UInt8", "String", "UInt64"], rest} =
               decode_header(header <> rows)

      assert {rows, "", nil} = decode_rows_continue(rest, decoding_types(types), nil)
      assert rows == [[1, "a", 100], [2, "b", 101]]
    end

    test "long column names and types do not retain the row payload" do
      name = String.duplicate("column_name_", 10)

      type =
        "Tuple(customer_account_internal_identifier UInt64, authorization_code_internal_identifier UInt32)"

      header = encode_names_and_types([name], [type])
      row = IO.iodata_to_binary(encode_row([{1, 2}], [type]))
      rows = :binary.copy(row, 10_000)

      assert {:ok, [decoded_name], [decoded_type], ^rows} =
               decode_header(IO.iodata_to_binary([header, rows]))

      assert decoded_name == name
      assert :binary.referenced_byte_size(decoded_name) == byte_size(decoded_name)
      assert decoded_type == type
      assert :binary.referenced_byte_size(decoded_type) == byte_size(decoded_type)
    end
  end

  describe "decode_rows_continue/3 (byte-by-byte)" do
    defp byte_by_byte(data, types) do
      binary = IO.iodata_to_binary(data)
      byte_by_byte(binary, decoding_types(types), _rows = [], _buffer = "", _state = nil)
    end

    defp byte_by_byte(<<byte, rest::bytes>>, types, rows, buffer, state) do
      {new_rows, buffer, state} = decode_rows_continue(<<buffer::bytes, byte>>, types, state)
      byte_by_byte(rest, types, rows ++ new_rows, buffer, state)
    end

    defp byte_by_byte(<<>>, _types, rows, buffer, state) do
      assert buffer == ""
      assert state == nil
      rows
    end

    test "simple types" do
      types = ["UInt8", "String", "UInt64"]

      rows = [
        [1, "a", 100],
        [2, "b", 200]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "arrays" do
      types = ["Array(UInt8)", "Array(Array(String))"]

      rows = [
        [[1], [["abc", "def"], ["xyz"]]],
        [[2], [["abc", "def", "xyz"]]],
        [[], [[], []]],
        [[], []]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "decimals" do
      types = [
        "Decimal32(4)",
        "Decimal64(4)",
        "Decimal128(4)",
        "Decimal256(4)"
      ]

      rows =
        [
          [
            Decimal.new("12.3456"),
            Decimal.new("78.9012"),
            Decimal.new("1234567890.1234"),
            Decimal.new("9876543210.5678")
          ],
          [
            Decimal.new("0.0001"),
            Decimal.new("0.0002"),
            Decimal.new("0.0003"),
            Decimal.new("0.0004")
          ]
        ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "maps" do
      types = ["Map(String, UInt32)", "Map(String, String)"]

      rows =
        [
          [%{}, %{}],
          [%{"a" => 1, "b" => 2}, %{"key" => "value"}],
          [%{"x" => 10, "y" => 20}, %{"foo" => "bar"}]
        ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "enums" do
      types = ["Enum8('a' = 1, 'b' = 2)", "Enum16('x' = 10, 'y' = 20)"]

      rows = [
        ["a", "y"],
        ["b", "x"]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "nullable" do
      types = ["Nullable(UInt32)", "Nullable(String)"]

      rows =
        [
          [100, "hello"],
          [nil, "world"],
          [200, nil]
        ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "fixed strings" do
      types = ["FixedString(5)", "FixedString(3)"]

      rows =
        [
          ["hello", "abc"],
          ["world", "xyz"]
        ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "json" do
      types = ["JSON", "JSON"]

      rows = [
        [%{"key" => "value"}, [1, 2, 3]],
        [nil, %{"another_key" => 42}]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "boolean" do
      types = ["Bool", "Bool"]

      rows = [
        [true, false],
        [false, true]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "date" do
      types = ["Date", "Date"]

      rows = [
        [~D[2022-01-01], ~D[2042-12-31]],
        [~D[2042-12-31], ~D[2022-01-01]]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "date32" do
      types = ["Date32", "Date32"]

      rows = [
        [~D[1960-01-01], ~D[2100-01-01]],
        [~D[2100-01-01], ~D[1960-01-01]]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "time" do
      types = ["Time", "Time"]

      rows = [
        [~T[12:34:56], ~T[23:45:01]],
        [~T[00:00:00], ~T[11:11:11]]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "time64" do
      types = ["Time64(3)", "Time64(6)"]

      rows = [
        [~T[12:34:56.789], ~T[23:45:01.123456]],
        [~T[00:00:00.000], ~T[11:11:11.111111]]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "datetime" do
      types = ["DateTime", "DateTime('UTC')", "DateTime('Asia/Tokyo')"]

      data = [
        [
          encode(:datetime, ~N[2022-01-01 12:00:00]),
          encode(:datetime, ~U[2022-01-01 12:00:00Z]),
          encode(:datetime, DateTime.new!(~D[2022-01-01], ~T[12:00:00], "Asia/Tokyo"))
        ],
        [
          encode(:datetime, ~N[2042-12-31 23:59:59]),
          encode(:datetime, ~U[2042-12-31 23:59:59Z]),
          encode(:datetime, DateTime.new!(~D[2042-12-31], ~T[23:59:59Z], "Asia/Tokyo"))
        ]
      ]

      assert byte_by_byte(data, types) == [
               [
                 ~N[2022-01-01 12:00:00],
                 ~U[2022-01-01 12:00:00Z],
                 DateTime.new!(~D[2022-01-01], ~T[12:00:00], "Asia/Tokyo")
               ],
               [
                 ~N[2042-12-31 23:59:59],
                 ~U[2042-12-31 23:59:59Z],
                 DateTime.new!(~D[2042-12-31], ~T[23:59:59Z], "Asia/Tokyo")
               ]
             ]
    end

    property "naive datetime matches Unix conversion" do
      check all seconds <- uint32_seconds() do
        expected = seconds |> DateTime.from_unix!() |> DateTime.to_naive()

        assert decode_rows(<<seconds::32-little>>, ["DateTime"]) == [[expected]]
      end
    end

    test "datetime64" do
      types = [
        "DateTime64(0)",
        "DateTime64(3)",
        "DateTime64(6, 'UTC')",
        "DateTime64(9, 'Asia/Tokyo')"
      ]

      data = [
        [
          encode({:datetime64, 1}, ~N[2022-01-01 12:00:00]),
          encode({:datetime64, 1_000}, ~N[2022-01-01 12:00:00.123]),
          encode({:datetime64, 1_000_000}, ~U[2022-01-01 12:00:00.123456Z]),
          encode(
            {:datetime64, 1_000_000_000},
            DateTime.new!(~D[2022-01-01], ~T[12:00:00.123456], "Asia/Tokyo")
            |> DateTime.shift_zone!("Etc/UTC")
          )
        ],
        [
          encode({:datetime64, 1}, ~N[2042-12-31 23:59:59]),
          encode({:datetime64, 1_000}, ~N[2042-12-31 23:59:59.987]),
          encode({:datetime64, 1_000_000}, ~U[2042-12-31 23:59:59.987654Z]),
          encode(
            {:datetime64, 1_000_000_000},
            DateTime.new!(~D[2042-12-31], ~T[23:59:59.987654], "Asia/Tokyo")
            |> DateTime.shift_zone!("Etc/UTC")
          )
        ]
      ]

      assert byte_by_byte(data, types) == [
               [
                 ~N[2022-01-01 12:00:00],
                 ~N[2022-01-01 12:00:00.123],
                 ~U[2022-01-01 12:00:00.123456Z],
                 DateTime.new!(~D[2022-01-01], ~T[12:00:00.123456], "Asia/Tokyo")
               ],
               [
                 ~N[2042-12-31 23:59:59],
                 ~N[2042-12-31 23:59:59.987],
                 ~U[2042-12-31 23:59:59.987654Z],
                 DateTime.new!(~D[2042-12-31], ~T[23:59:59.987654], "Asia/Tokyo")
               ]
             ]
    end

    test "datetime64 before the Unix epoch" do
      assert decode_rows(<<-1::64-little-signed>>, ["DateTime64(3)"]) ==
               [[~N[1969-12-31 23:59:59.999]]]

      assert decode_rows(<<-1::64-little-signed>>, ["DateTime64(9)"]) ==
               [[~N[1969-12-31 23:59:59.999999]]]
    end

    property "naive datetime64 matches Unix conversion across all precisions" do
      check all {precision, ticks} <- datetime64_ticks(), max_runs: 250 do
        time_unit = Integer.pow(10, precision)
        type = "DateTime64(#{precision})"
        expected = ticks |> DateTime.from_unix!(time_unit) |> DateTime.to_naive()

        assert decode_rows(<<ticks::64-little-signed>>, [type]) == [[expected]]
      end
    end

    test "integers" do
      types = [
        "UInt8",
        "UInt16",
        "UInt32",
        "UInt64",
        "UInt128",
        "UInt256",
        "Int8",
        "Int16",
        "Int32",
        "Int64",
        "Int128",
        "Int256"
      ]

      rows =
        [
          [0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0],
          [
            (1 <<< 8) - 1,
            (1 <<< 16) - 1,
            (1 <<< 32) - 1,
            (1 <<< 64) - 1,
            (1 <<< 128) - 1,
            (1 <<< 256) - 1,
            -(1 <<< 7),
            -(1 <<< 15),
            -(1 <<< 31),
            -(1 <<< 63),
            -(1 <<< 127),
            -(1 <<< 255)
          ]
        ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "floats" do
      types = ["Float32", "Float64"]

      rows = [
        [3.14159, 2.718281828459045],
        [-1.5, 0.0]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == [
               [3.141590118408203, 2.718281828459045],
               [-1.5, 0.0]
             ]
    end

    test "uuid" do
      types = ["UUID", "UUID"]

      rows = [
        [Ecto.UUID.bingenerate(), Ecto.UUID.bingenerate()],
        [Ecto.UUID.bingenerate(), Ecto.UUID.bingenerate()]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "ipv4" do
      types = ["IPv4", "IPv4"]

      rows = [
        [{192, 168, 1, 1}, {10, 0, 0, 1}],
        [{127, 0, 0, 1}, {8, 8, 8, 8}]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "ipv6" do
      types = ["IPv6", "IPv6"]

      rows = [
        [
          {0x2001, 0x0DB8, 0x85A3, 0x0000, 0x0000, 0x8A2E, 0x0370, 0x7334},
          {0xFE80, 0x0000, 0x0000, 0x0000, 0x0202, 0xB3FF, 0xFE1E, 0x8329}
        ],
        [
          {0x2001, 0x4860, 0x4860, 0x0000, 0x0000, 0x0000, 0x0000, 0x8888},
          {0x2606, 0x4700, 0x4700, 0x0000, 0x0000, 0x0000, 0x0000, 0x1111}
        ]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "point" do
      types = ["Point", "Point"]

      rows = [
        [{10, 10}, {20, 20}],
        [{-5.5, 4.4}, {0.0, 0.0}]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "variants" do
      types = ["Variant(String, UInt32)", "Variant(Array(String), Map(String, String))"]

      rows = [
        ["hello", ["a", "b", "c"]],
        [12345, %{"key" => "value"}],
        [nil, nil]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "tuples" do
      types = ["Tuple(String, UInt32)", "Tuple(Array(String), Map(String, String))"]

      rows = [
        [{"hello", 100}, {["a", "b"], %{"key" => "value"}}],
        [{"world", 200}, {["x", "y", "z"], %{"foo" => "bar"}}]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "dynamic" do
      types = ["Dynamic", "Dynamic"]

      rows = [
        ["hello", 1],
        [3.14, Date.utc_today()],
        [[], "hello"],
        [[], []]
      ]

      assert rows |> encode_rows(types) |> byte_by_byte(types) == rows
    end

    test "long strings and binaries" do
      long_string = String.duplicate("a", 50_000)
      long_binary = String.duplicate(<<0xA>>, 50_000)

      data =
        [
          [encode(:string, long_string), encode(:binary, long_binary)],
          [encode(:string, long_string <> "b"), encode(:binary, long_binary <> <<0xB>>)]
        ]

      assert byte_by_byte(data, [:string, :binary]) == [
               [long_string, long_binary],
               [long_string <> "b", long_binary <> <<0xB>>]
             ]
    end
  end

  defp uint32_seconds do
    one_of([
      member_of([0, 1, 86_399, 86_400, 0xFFFFFFFF]),
      integer(0..0xFFFFFFFF)
    ])
  end

  defp datetime64_ticks do
    gen all precision <- integer(0..9),
            seconds <-
              one_of([
                member_of([-2_208_988_800, -2, -1, 0, 1, 4_102_444_800]),
                integer(-2_208_988_800..4_102_444_800)
              ]),
            nanoseconds <-
              one_of([
                member_of([0, 1, 999, 1_000, 999_999, 1_000_000, 999_999_999]),
                integer(0..999_999_999)
              ]) do
      time_unit = Integer.pow(10, precision)
      ticks = seconds * time_unit + div(nanoseconds * time_unit, 1_000_000_000)
      {precision, ticks}
    end
  end
end
