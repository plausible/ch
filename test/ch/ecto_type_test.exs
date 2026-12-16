defmodule Ch.EctoTypeTest do
  use ExUnit.Case, async: true

  describe "init" do
    test "no :type or :raw" do
      assert_raise ArgumentError, fn -> Ecto.ParameterizedType.init(Ch, []) end
    end

    test "with :type" do
      assert {:parameterized, {Ch, :string}} = Ecto.ParameterizedType.init(Ch, type: "String")
    end

    test "with :raw" do
      assert {:parameterized, {Ch, :string}} = Ecto.ParameterizedType.init(Ch, raw: "String")
    end
  end

  test "String" do
    assert {:parameterized, {Ch, :string}} =
             type = Ecto.ParameterizedType.init(Ch, type: "String")

    assert Ecto.Type.type(type) == :string
    assert Ecto.Type.format(type) == "#Ch<String>"

    assert {:ok, "something"} = Ecto.Type.cast(type, "something")
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, :something)
    assert :error = Ecto.Type.cast(type, ~c"something")
    assert :error = Ecto.Type.cast(type, 123)

    assert {:ok, "something"} = Ecto.Type.dump(type, "something")
    assert {:ok, "something"} = Ecto.Type.load(type, "something")
  end

  test "Nullable(String)" do
    assert {:parameterized, {Ch, {:nullable, :string}}} =
             type = Ecto.ParameterizedType.init(Ch, type: "Nullable(String)")

    assert Ecto.Type.type(type) == :string
    assert Ecto.Type.format(type) == "#Ch<Nullable(String)>"

    assert {:ok, "something"} = Ecto.Type.cast(type, "something")
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, ~c"something")
    assert :error = Ecto.Type.cast(type, :something)
    assert :error = Ecto.Type.cast(type, 123)

    assert {:ok, "something"} = Ecto.Type.dump(type, "something")
    assert {:ok, "something"} = Ecto.Type.load(type, "something")
  end

  test "LowCardinality(String)" do
    assert {:parameterized, {Ch, {:low_cardinality, :string}}} =
             type = Ecto.ParameterizedType.init(Ch, type: "LowCardinality(String)")

    assert Ecto.Type.type(type) == :string
    assert Ecto.Type.format(type) == "#Ch<LowCardinality(String)>"

    assert {:ok, "something"} = Ecto.Type.cast(type, "something")
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, :something)
    assert :error = Ecto.Type.cast(type, ~c"something")
    assert :error = Ecto.Type.cast(type, 123)

    assert {:ok, "something"} = Ecto.Type.dump(type, "something")
    assert {:ok, "something"} = Ecto.Type.load(type, "something")
  end

  test "Array(String)" do
    assert {:parameterized, {Ch, {:array, :string}}} =
             type = Ecto.ParameterizedType.init(Ch, type: "Array(String)")

    assert Ecto.Type.type(type) == {:array, :string}
    assert Ecto.Type.format(type) == "#Ch<Array(String)>"

    assert {:ok, ["something"]} = Ecto.Type.cast(type, ["something"])
    assert {:ok, []} = Ecto.Type.cast(type, [])
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, [~c"something"])
    assert :error = Ecto.Type.cast(type, [:something])
    assert :error = Ecto.Type.cast(type, [123])
    assert :error = Ecto.Type.cast(type, 123)

    assert {:ok, ["something"]} = Ecto.Type.dump(type, ["something"])
    assert {:ok, ["something"]} = Ecto.Type.load(type, ["something"])
  end

  test "{:array, String}" do
    assert {:array, {:parameterized, {Ch, :string}}} =
             type = {:array, Ecto.ParameterizedType.init(Ch, type: "String")}

    assert Ecto.Type.type(type) == {:array, :string}
    assert Ecto.Type.format(type) == "{:array, #Ch<String>}"

    assert {:ok, ["something"]} = Ecto.Type.cast(type, ["something"])
    assert {:ok, []} = Ecto.Type.cast(type, [])
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, [:something])
    assert :error = Ecto.Type.cast(type, [~c"something"])
    assert :error = Ecto.Type.cast(type, [123])
    assert :error = Ecto.Type.cast(type, 123)

    assert {:ok, ["something"]} = Ecto.Type.dump(type, ["something"])
    assert {:ok, ["something"]} = Ecto.Type.load(type, ["something"])
  end

  test "Tuple(String, Int64)" do
    assert {:parameterized, {Ch, {:tuple, [:string, :i64]}}} =
             type = Ecto.ParameterizedType.init(Ch, type: "Tuple(String, Int64)")

    assert Ecto.Type.type(type) == :any
    assert Ecto.Type.format(type) == "#Ch<Tuple(String, Int64)>"

    assert {:ok, {"something", 42}} = Ecto.Type.cast(type, {"something", 42})
    assert {:ok, {"something", 42}} = Ecto.Type.cast(type, ["something", 42])
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, {42, "something"})
    assert :error = Ecto.Type.cast(type, {"something"})
    assert :error = Ecto.Type.cast(type, "something")

    assert {:ok, {"something", 42}} = Ecto.Type.dump(type, {"something", 42})
    assert {:ok, {"something", 42}} = Ecto.Type.load(type, {"something", 42})
  end

  test "Variant(UInt64, String, Array(UInt64))" do
    assert {:parameterized, {Ch, {:variant, [{:array, :u64}, :string, :u64]}}} =
             type =
             Ecto.ParameterizedType.init(Ch, type: "Variant(UInt64, String, Array(UInt64))")

    assert Ecto.Type.type(type) == :any
    assert Ecto.Type.format(type) == "#Ch<Variant(Array(UInt64), String, UInt64)>"

    assert {:ok, [1]} = Ecto.Type.cast(type, [1])
    assert {:ok, 0} = Ecto.Type.cast(type, 0)
    assert {:ok, "Hello, World!"} = Ecto.Type.cast(type, "Hello, World!")
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, {42, "something"})

    assert {:ok, [1]} = Ecto.Type.dump(type, [1])
    assert {:ok, 0} = Ecto.Type.dump(type, 0)
    assert {:ok, "Hello, World!"} = Ecto.Type.dump(type, "Hello, World!")
  end

  test "Dynamic" do
    assert {:parameterized, {Ch, :dynamic}} =
             type = Ecto.ParameterizedType.init(Ch, type: "Dynamic")

    assert Ecto.Type.type(type) == :any
    assert Ecto.Type.format(type) == "#Ch<Dynamic>"

    assert {:ok, [1]} = Ecto.Type.cast(type, [1])
    assert {:ok, 0} = Ecto.Type.cast(type, 0)
    assert {:ok, "Hello, World!"} = Ecto.Type.cast(type, "Hello, World!")
    assert {:ok, nil} = Ecto.Type.cast(type, nil)
    assert {:ok, {42, "something"}} = Ecto.Type.cast(type, {42, "something"})

    assert {:ok, [1]} = Ecto.Type.dump(type, [1])
    assert {:ok, 0} = Ecto.Type.dump(type, 0)
    assert {:ok, "Hello, World!"} = Ecto.Type.dump(type, "Hello, World!")
  end

  test "Dynamic(max_types=10)" do
    assert {:parameterized, {Ch, :dynamic}} =
             type = Ecto.ParameterizedType.init(Ch, type: "Dynamic(max_types=10)")

    assert Ecto.Type.type(type) == :any
    assert Ecto.Type.format(type) == "#Ch<Dynamic>"

    assert {:ok, [1]} = Ecto.Type.cast(type, [1])
    assert {:ok, 0} = Ecto.Type.cast(type, 0)
    assert {:ok, "Hello, World!"} = Ecto.Type.cast(type, "Hello, World!")
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert {:ok, [1]} = Ecto.Type.dump(type, [1])
    assert {:ok, 0} = Ecto.Type.dump(type, 0)
    assert {:ok, "Hello, World!"} = Ecto.Type.dump(type, "Hello, World!")
  end

  test "JSON" do
    assert {:parameterized, {Ch, :json}} =
             type = Ecto.ParameterizedType.init(Ch, type: "JSON")

    assert Ecto.Type.type(type) == :map
    assert Ecto.Type.format(type) == "#Ch<JSON>"

    assert {:ok, %{}} = Ecto.Type.cast(type, %{})
    assert {:ok, %{data: "Hello, World!"}} = Ecto.Type.cast(type, %{data: "Hello, World!"})
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, {42, "something"})
    assert :error = Ecto.Type.cast(type, 1)
    assert :error = Ecto.Type.cast(type, "{}")
    assert :error = Ecto.Type.cast(type, [])

    assert {:ok, %{}} = Ecto.Type.dump(type, %{})
    assert {:ok, %{data: "Hello, World!"}} = Ecto.Type.dump(type, %{data: "Hello, World!"})
  end

  # TODO check size?
  for size <- [8, 16, 32, 64, 128, 256] do
    for {encoded, decoded} <- [{"Int#{size}", :"i#{size}"}, {"UInt#{size}", :"u#{size}"}] do
      test encoded do
        assert {:parameterized, {Ch, unquote(decoded)}} =
                 type = Ecto.ParameterizedType.init(Ch, type: unquote(encoded))

        assert Ecto.Type.type(type) == :integer
        assert Ecto.Type.format(type) == "#Ch<#{unquote(encoded)}>"

        assert {:ok, 1} = Ecto.Type.cast(type, 1)
        assert {:ok, 1} = Ecto.Type.cast(type, "1")
        assert {:ok, nil} = Ecto.Type.cast(type, nil)
        assert :error = Ecto.Type.cast(type, "asdf")

        assert {:ok, 1} = Ecto.Type.dump(type, 1)
        assert {:ok, 1} = Ecto.Type.load(type, 1)
      end
    end
  end

  for {encoded, boundary, value} <- [
        {"Int128", "minimum", -Bitwise.bsl(1, 127)},
        {"Int128", "maximum", Bitwise.bsl(1, 127) - 1},
        {"UInt128", "maximum", Bitwise.bsl(1, 128) - 1},
        {"Int256", "minimum", -Bitwise.bsl(1, 255)},
        {"Int256", "maximum", Bitwise.bsl(1, 255) - 1},
        {"UInt256", "maximum", Bitwise.bsl(1, 256) - 1}
      ] do
    test "#{encoded} casts its #{boundary} value from a string" do
      type = Ecto.ParameterizedType.init(Ch, type: unquote(encoded))
      value = unquote(value)

      assert {:ok, ^value} = Ecto.Type.cast(type, Integer.to_string(value))
    end
  end

  test "UInt256 casts plus-prefixed and nested maximum values from strings" do
    value = Bitwise.bsl(1, 256) - 1
    string = Integer.to_string(value)
    type = Ecto.ParameterizedType.init(Ch, type: "UInt256")
    array_type = Ecto.ParameterizedType.init(Ch, type: "Array(UInt256)")
    nested_array_type = Ecto.ParameterizedType.init(Ch, type: "Array(Array(UInt256))")

    assert {:ok, ^value} = Ecto.Type.cast(type, "+" <> string)
    assert {:ok, [^value]} = Ecto.Type.cast(array_type, [string])
    assert {:ok, [[^value]]} = Ecto.Type.cast(nested_array_type, [[string]])
  end

  test "UInt256 rejects unnecessarily large integer strings" do
    type = Ecto.ParameterizedType.init(Ch, type: "UInt256")

    assert :error = Ecto.Type.cast(type, String.duplicate("9", 80))
  end

  test "Map(String, UInt64)" do
    assert {:parameterized, {Ch, {:map, :string, :u64}}} =
             type = Ecto.ParameterizedType.init(Ch, type: "Map(String, UInt64)")

    assert Ecto.Type.type(type) == :map
    assert Ecto.Type.format(type) == "#Ch<Map(String, UInt64)>"

    assert {:ok, %{"answer" => 42}} = Ecto.Type.cast(type, %{"answer" => 42})
    assert {:ok, %{"answer" => 42}} = Ecto.Type.cast(type, [{"answer", 42}])
    assert {:ok, nil} = Ecto.Type.cast(type, nil)
    assert :error = Ecto.Type.cast(type, %{42 => 42})
    assert :error = Ecto.Type.cast(type, [{"answer"}])
    assert :error = Ecto.Type.cast(type, "answer")

    assert {:ok, %{"answer" => 42}} = Ecto.Type.dump(type, %{"answer" => 42})
    assert {:ok, %{"answer" => 42}} = Ecto.Type.load(type, %{"answer" => 42})
  end

  for size <- [32, 64] do
    test "Float#{size}" do
      assert {:parameterized, {Ch, unquote(:"f#{size}")}} =
               type = Ecto.ParameterizedType.init(Ch, type: unquote("Float#{size}"))

      assert Ecto.Type.type(type) == :float
      assert Ecto.Type.format(type) == "#Ch<Float#{unquote(size)}>"

      assert {:ok, 1.0} = Ecto.Type.cast(type, 1.0)
      assert {:ok, 1.0} = Ecto.Type.cast(type, 1)
      assert {:ok, 1.0} = Ecto.Type.cast(type, "1.0")
      assert {:ok, nil} = Ecto.Type.cast(type, nil)

      assert :error = Ecto.Type.cast(type, "asdf")

      assert {:ok, 1.0} = Ecto.Type.dump(type, 1.0)
      assert {:ok, 1.0} = Ecto.Type.load(type, 1.0)
    end
  end

  test "Date" do
    assert {:parameterized, {Ch, :date}} = type = Ecto.ParameterizedType.init(Ch, type: "Date")

    assert Ecto.Type.type(type) == :date
    assert Ecto.Type.format(type) == "#Ch<Date>"

    assert {:ok, ~D[2001-01-01]} = Ecto.Type.cast(type, ~D[2001-01-01])
    assert {:ok, ~D[2001-01-01]} = Ecto.Type.cast(type, "2001-01-01")
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, "asdf")

    assert {:ok, ~D[2001-01-01]} = Ecto.Type.dump(type, ~D[2001-01-01])
    assert {:ok, ~D[2001-01-01]} = Ecto.Type.load(type, ~D[2001-01-01])
  end

  test "Date32" do
    assert {:parameterized, {Ch, :date32}} =
             type = Ecto.ParameterizedType.init(Ch, type: "Date32")

    assert Ecto.Type.type(type) == :date
    assert Ecto.Type.format(type) == "#Ch<Date32>"

    assert {:ok, ~D[2001-01-01]} = Ecto.Type.cast(type, ~D[2001-01-01])
    assert {:ok, ~D[2001-01-01]} = Ecto.Type.cast(type, "2001-01-01")
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, "asdf")

    assert {:ok, ~D[2001-01-01]} = Ecto.Type.dump(type, ~D[2001-01-01])
    assert {:ok, ~D[2001-01-01]} = Ecto.Type.load(type, ~D[2001-01-01])
  end

  test "casting a non-UTC DateTime preserves local date and time for timezone-less types" do
    utc = ~U[2026-01-01 17:30:00.123456Z]
    datetime = DateTime.shift_zone!(utc, "Asia/Taipei")

    for {name, expected} <- [
          {"Date", ~D[2026-01-02]},
          {"Date32", ~D[2026-01-02]},
          {"DateTime", ~N[2026-01-02 01:30:00]},
          {"DateTime64(6)", ~N[2026-01-02 01:30:00.123456]},
          {"DateTime('UTC')", DateTime.truncate(utc, :second)},
          {"DateTime64(6, 'UTC')", utc}
        ] do
      type = Ecto.ParameterizedType.init(Ch, type: name)
      assert Ecto.Type.cast(type, datetime) == {:ok, expected}, "unexpected cast for #{name}"
    end
  end

  test "Time" do
    assert {:parameterized, {Ch, :time}} = type = Ecto.ParameterizedType.init(Ch, type: "Time")

    assert Ecto.Type.type(type) == :time
    assert Ecto.Type.format(type) == "#Ch<Time>"

    assert {:ok, ~T[12:34:56]} = Ecto.Type.cast(type, ~T[12:34:56])
    assert {:ok, ~T[12:34:56]} = Ecto.Type.cast(type, "12:34:56")
    assert {:ok, ~T[12:34:56]} = Ecto.Type.cast(type, ~T[12:34:56.123456])
    assert {:ok, ~T[12:34:56]} = Ecto.Type.cast(type, "12:34:56.123456")
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, "asdf")

    assert {:ok, ~T[12:34:56]} = Ecto.Type.dump(type, ~T[12:34:56])
    assert {:ok, ~T[12:34:56]} = Ecto.Type.load(type, ~T[12:34:56])
  end

  for precision <- [0, 3, 6, 9] do
    test "Time64(#{precision}) preserves microseconds until encoding" do
      assert {:parameterized, {Ch, {:time64, unquote(precision)}}} =
               type = Ecto.ParameterizedType.init(Ch, type: unquote("Time64(#{precision})"))

      assert Ecto.Type.type(type) == :time_usec
      assert Ecto.Type.format(type) == unquote("#Ch<Time64(#{precision})>")

      assert {:ok, ~T[12:34:56.123456]} = Ecto.Type.cast(type, ~T[12:34:56.123456])
      assert {:ok, ~T[12:34:56.123456]} = Ecto.Type.cast(type, "12:34:56.123456")
      assert {:ok, ~T[12:34:56.123000]} = Ecto.Type.cast(type, ~T[12:34:56.123])
      assert {:ok, ~T[12:34:56.123000]} = Ecto.Type.cast(type, "12:34:56.123")
      assert {:ok, ~T[12:34:56.000000]} = Ecto.Type.cast(type, ~T[12:34:56])
      assert {:ok, ~T[12:34:56.000000]} = Ecto.Type.cast(type, "12:34:56")
      assert {:ok, nil} = Ecto.Type.cast(type, nil)

      assert :error = Ecto.Type.cast(type, "asdf")
      assert :error = Ecto.Type.cast(type, "24:00:00")

      assert {:ok, ~T[12:34:56.123456]} = Ecto.Type.dump(type, ~T[12:34:56.123456])
      assert {:ok, ~T[12:34:56.123456]} = Ecto.Type.load(type, ~T[12:34:56.123456])
    end
  end

  test "Time64 wrappers preserve microseconds" do
    for precision <- [0, 3, 6, 9],
        raw <- [
          "Nullable(Time64(#{precision}))",
          "LowCardinality(Time64(#{precision}))",
          "SimpleAggregateFunction(any, Time64(#{precision}))"
        ] do
      type = Ecto.ParameterizedType.init(Ch, type: raw)

      assert Ecto.Type.type(type) == :time_usec
      assert {:ok, ~T[12:34:56.123456]} = Ecto.Type.cast(type, ~T[12:34:56.123456])
      assert {:ok, ~T[12:34:56.123456]} = Ecto.Type.cast(type, "12:34:56.123456")
      assert {:ok, nil} = Ecto.Type.cast(type, nil)
      assert :error = Ecto.Type.cast(type, "asdf")
    end
  end

  test "arrays containing Time64 preserve microseconds" do
    for precision <- [0, 3, 6, 9],
        type <- [
          Ecto.ParameterizedType.init(Ch, type: "Array(Time64(#{precision}))"),
          Ecto.ParameterizedType.init(Ch,
            type: "Array(LowCardinality(Nullable(Time64(#{precision}))))"
          ),
          {:array, Ecto.ParameterizedType.init(Ch, type: "Time64(#{precision})")}
        ] do
      assert Ecto.Type.type(type) == {:array, :time_usec}

      assert {:ok, [~T[12:34:56.123456], ~T[12:34:56.123456], nil]} =
               Ecto.Type.cast(type, [~T[12:34:56.123456], "12:34:56.123456", nil])

      assert {:ok, []} = Ecto.Type.cast(type, [])
      assert {:ok, nil} = Ecto.Type.cast(type, nil)
      assert :error = Ecto.Type.cast(type, ["asdf"])
    end
  end

  test "Bool" do
    assert {:parameterized, {Ch, :boolean}} = type = Ecto.ParameterizedType.init(Ch, type: "Bool")

    assert Ecto.Type.type(type) == :boolean
    assert Ecto.Type.format(type) == "#Ch<Bool>"

    assert {:ok, true} = Ecto.Type.cast(type, true)
    assert {:ok, false} = Ecto.Type.cast(type, false)
    assert {:ok, true} = Ecto.Type.cast(type, "true")
    assert {:ok, nil} = Ecto.Type.cast(type, nil)
    assert :error = Ecto.Type.cast(type, "asdf")

    assert {:ok, true} = Ecto.Type.dump(type, true)
    assert {:ok, true} = Ecto.Type.load(type, true)
  end

  test "DateTime" do
    assert {:parameterized, {Ch, :datetime}} =
             type = Ecto.ParameterizedType.init(Ch, type: "DateTime")

    assert Ecto.Type.type(type) == :naive_datetime
    assert Ecto.Type.format(type) == "#Ch<DateTime>"

    assert {:ok, ~N[2001-01-01 12:00:00]} = Ecto.Type.cast(type, ~N[2001-01-01 12:00:00])
    assert {:ok, ~N[2001-01-01 12:00:00]} = Ecto.Type.cast(type, "2001-01-01 12:00:00")
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, "asdf")

    assert {:ok, ~N[2001-01-01 12:00:00]} = Ecto.Type.dump(type, ~N[2001-01-01 12:00:00])
    assert {:ok, ~N[2001-01-01 12:00:00]} = Ecto.Type.load(type, ~N[2001-01-01 12:00:00])
  end

  test "DateTime('UTC')" do
    assert {:parameterized, {Ch, {:datetime, "UTC"}}} =
             type = Ecto.ParameterizedType.init(Ch, type: "DateTime('UTC')")

    assert Ecto.Type.type(type) == :utc_datetime
    assert Ecto.Type.format(type) == "#Ch<DateTime('UTC')>"

    assert {:ok, ~U[2001-01-01 12:00:00Z]} = Ecto.Type.cast(type, ~U[2001-01-01 12:00:00Z])
    assert {:ok, ~U[2001-01-01 12:00:00Z]} = Ecto.Type.cast(type, "2001-01-01 12:00:00Z")
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, "asdf")

    assert {:ok, ~U[2001-01-01 12:00:00Z]} = Ecto.Type.dump(type, ~U[2001-01-01 12:00:00Z])
    assert {:ok, ~U[2001-01-01 12:00:00Z]} = Ecto.Type.load(type, ~U[2001-01-01 12:00:00Z])
  end

  test "DateTime('Europe/Vienna')" do
    assert {:parameterized, {Ch, {:datetime, "Europe/Vienna"}}} =
             type = Ecto.ParameterizedType.init(Ch, type: "DateTime('Europe/Vienna')")

    assert Ecto.Type.type(type) == :utc_datetime
    assert Ecto.Type.format(type) == "#Ch<DateTime('Europe/Vienna')>"

    assert {:ok, ~U[2001-01-01 12:00:00Z]} = Ecto.Type.cast(type, ~U[2001-01-01 12:00:00Z])
    assert {:ok, ~U[2001-01-01 12:00:00Z]} = Ecto.Type.cast(type, "2001-01-01 12:00:00Z")
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, "asdf")

    assert {:ok, ~U[2001-01-01 12:00:00Z]} = Ecto.Type.dump(type, ~U[2001-01-01 12:00:00Z])
    assert {:ok, ~U[2001-01-01 12:00:00Z]} = Ecto.Type.load(type, ~U[2001-01-01 12:00:00Z])
  end

  # TODO truncate?
  test "DateTime64(3)" do
    assert {:parameterized, {Ch, {:datetime64, 3}}} =
             type = Ecto.ParameterizedType.init(Ch, type: "DateTime64(3)")

    assert Ecto.Type.type(type) == :naive_datetime_usec
    assert Ecto.Type.format(type) == "#Ch<DateTime64(3)>"

    assert {:ok, ~N[2001-01-01 12:00:00.123456]} =
             Ecto.Type.cast(type, ~N[2001-01-01 12:00:00.123456])

    assert {:ok, ~N[2001-01-01 12:00:00.123456]} =
             Ecto.Type.cast(type, "2001-01-01 12:00:00.123456")

    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, "asdf")

    assert {:ok, ~N[2001-01-01 12:00:00.123456]} =
             Ecto.Type.dump(type, ~N[2001-01-01 12:00:00.123456])

    assert {:ok, ~N[2001-01-01 12:00:00.123456]} =
             Ecto.Type.load(type, ~N[2001-01-01 12:00:00.123456])
  end

  # TODO truncate?
  test "DateTime64(3, 'UTC')" do
    assert {:parameterized, {Ch, {:datetime64, 3, "UTC"}}} =
             type = Ecto.ParameterizedType.init(Ch, type: "DateTime64(3, 'UTC')")

    assert Ecto.Type.type(type) == :utc_datetime_usec
    assert Ecto.Type.format(type) == "#Ch<DateTime64(3, 'UTC')>"

    assert {:ok, ~U[2001-01-01 12:00:00.123456Z]} =
             Ecto.Type.cast(type, ~U[2001-01-01 12:00:00.123456Z])

    assert {:ok, ~U[2001-01-01 12:00:00.123456Z]} =
             Ecto.Type.cast(type, "2001-01-01 12:00:00.123456Z")

    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, "asdf")

    assert {:ok, ~U[2001-01-01 12:00:00.123456Z]} =
             Ecto.Type.dump(type, ~U[2001-01-01 12:00:00.123456Z])

    assert {:ok, ~U[2001-01-01 12:00:00.123456Z]} =
             Ecto.Type.load(type, ~U[2001-01-01 12:00:00.123456Z])
  end

  test "DateTime64(3, 'Asia/Taipei')" do
    assert {:parameterized, {Ch, {:datetime64, 3, "Asia/Taipei"}}} =
             type = Ecto.ParameterizedType.init(Ch, type: "DateTime64(3, 'Asia/Taipei')")

    assert Ecto.Type.type(type) == :utc_datetime_usec
    assert Ecto.Type.format(type) == "#Ch<DateTime64(3, 'Asia/Taipei')>"

    assert {:ok, ~U[2001-01-01 12:00:00.123456Z]} =
             Ecto.Type.cast(type, ~U[2001-01-01 12:00:00.123456Z])

    assert {:ok, ~U[2001-01-01 12:00:00.123456Z]} =
             Ecto.Type.cast(type, "2001-01-01 12:00:00.123456Z")

    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, "asdf")

    assert {:ok, ~U[2001-01-01 12:00:00.123456Z]} =
             Ecto.Type.dump(type, ~U[2001-01-01 12:00:00.123456Z])

    assert {:ok, ~U[2001-01-01 12:00:00.123456Z]} =
             Ecto.Type.load(type, ~U[2001-01-01 12:00:00.123456Z])
  end

  test "SimpleAggregateFunction(any, String)" do
    assert {:parameterized, {Ch, {:simple_aggregate_function, "any", :string}}} =
             type = Ecto.ParameterizedType.init(Ch, type: "SimpleAggregateFunction(any, String)")

    assert Ecto.Type.type(type) == :string
    assert Ecto.Type.format(type) == "#Ch<SimpleAggregateFunction(any, String)>"

    assert {:ok, "something"} = Ecto.Type.cast(type, "something")
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, :something)
    assert :error = Ecto.Type.cast(type, ~c"something")
    assert :error = Ecto.Type.cast(type, 123)

    assert {:ok, "something"} = Ecto.Type.dump(type, "something")
    assert {:ok, "something"} = Ecto.Type.load(type, "something")
  end

  test "SimpleAggregateFunction(groupArrayArray, Array(DateTime('UTC')))" do
    assert {:parameterized,
            {Ch, {:simple_aggregate_function, "groupArrayArray", {:array, {:datetime, "UTC"}}}}} =
             type =
             Ecto.ParameterizedType.init(Ch,
               type: "SimpleAggregateFunction(groupArrayArray, Array(DateTime('UTC')))"
             )

    assert Ecto.Type.type(type) == {:array, :utc_datetime}

    assert Ecto.Type.format(type) ==
             "#Ch<SimpleAggregateFunction(groupArrayArray, Array(DateTime('UTC')))>"

    assert {:ok, [~U[2022-11-24 11:57:23Z]]} = Ecto.Type.cast(type, [~U[2022-11-24 11:57:23Z]])
    assert {:ok, [~U[2022-11-24 11:57:23Z]]} = Ecto.Type.cast(type, ["2022-11-24 11:57:23Z"])
    assert {:ok, []} = Ecto.Type.cast(type, [])
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, [~c"something"])
    assert :error = Ecto.Type.cast(type, [:something])
    assert :error = Ecto.Type.cast(type, [123])
    assert :error = Ecto.Type.cast(type, 123)

    assert {:ok, "no-op"} = Ecto.Type.dump(type, "no-op")
    assert {:ok, "no-op"} = Ecto.Type.load(type, "no-op")
  end

  # TODO check size?
  test "FixedString(3)" do
    assert {:parameterized, {Ch, {:fixed_string, 3}}} =
             type = Ecto.ParameterizedType.init(Ch, type: "FixedString(3)")

    assert Ecto.Type.type(type) == :string
    assert Ecto.Type.format(type) == "#Ch<FixedString(3)>"

    assert {:ok, "som"} = Ecto.Type.cast(type, "som")
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, ~c"som")
    assert :error = Ecto.Type.cast(type, :som)
    assert :error = Ecto.Type.cast(type, 123)

    assert {:ok, "som"} = Ecto.Type.dump(type, "som")
    assert {:ok, "som"} = Ecto.Type.load(type, "som")
  end

  # TODO Ecto.Enum options?
  for size <- [8, 16] do
    decoded = :"enum#{size}"
    encoded = "Enum#{size}"
    full_encoded = encoded <> "('hello' = 1, 'world' = 2)"

    test full_encoded do
      assert {:parameterized, {Ch, {unquote(decoded), [{"hello", 1}, {"world", 2}]}}} =
               type = Ecto.ParameterizedType.init(Ch, type: unquote(full_encoded))

      assert Ecto.Type.type(type) == :any
      assert Ecto.Type.format(type) == "#Ch<#{unquote(full_encoded)}>"

      assert {:ok, "hello"} = Ecto.Type.cast(type, "hello")
      assert {:ok, "world"} = Ecto.Type.cast(type, "world")
      assert {:ok, 1} = Ecto.Type.cast(type, 1)
      assert {:ok, 2} = Ecto.Type.cast(type, 2)
      assert {:ok, nil} = Ecto.Type.cast(type, nil)

      assert :error = Ecto.Type.cast(type, "hi")
      assert :error = Ecto.Type.cast(type, :hello)
      assert :error = Ecto.Type.cast(type, :world)

      assert {:ok, "hello"} = Ecto.Type.dump(type, "hello")
      assert {:ok, "world"} = Ecto.Type.dump(type, "world")
      assert {:ok, 1} = Ecto.Type.dump(type, 1)
      assert {:ok, 2} = Ecto.Type.dump(type, 2)

      assert {:ok, "hello"} = Ecto.Type.load(type, "hello")
      assert {:ok, "world"} = Ecto.Type.load(type, "world")
      assert {:ok, 1} = Ecto.Type.load(type, 1)
      assert {:ok, 2} = Ecto.Type.load(type, 2)
    end
  end

  test "UUID" do
    assert {:parameterized, {Ch, :uuid}} = type = Ecto.ParameterizedType.init(Ch, type: "UUID")

    assert Ecto.Type.type(type) == Ecto.UUID
    assert Ecto.Type.format(type) == "#Ch<UUID>"

    uuid = Ecto.UUID.generate()
    bin_uuid = Ecto.UUID.dump!(uuid)

    assert {:ok, ^uuid} = Ecto.Type.cast(type, uuid)
    assert {:ok, ^uuid} = Ecto.Type.cast(type, bin_uuid)
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert {:ok, ^uuid} = Ecto.Type.dump(type, uuid)
    assert {:ok, ^bin_uuid} = Ecto.Type.load(type, bin_uuid)
  end

  test "IPv4" do
    assert {:parameterized, {Ch, :ipv4}} = type = Ecto.ParameterizedType.init(Ch, type: "IPv4")

    assert Ecto.Type.type(type) == :any
    assert Ecto.Type.format(type) == "#Ch<IPv4>"

    assert {:ok, {127, 0, 0, 1}} = Ecto.Type.cast(type, "127.0.0.1")
    assert {:ok, {127, 0, 0, 1}} = Ecto.Type.cast(type, ~c"127.0.0.1")
    assert {:ok, {127, 0, 0, 1}} = Ecto.Type.cast(type, {127, 0, 0, 1})
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, "::1")
    assert :error = Ecto.Type.cast(type, ~c"::1")
    assert :error = Ecto.Type.cast(type, 127)

    assert {:ok, {127, 0, 0, 1}} = Ecto.Type.dump(type, {127, 0, 0, 1})
    assert {:ok, {127, 0, 0, 1}} = Ecto.Type.load(type, {127, 0, 0, 1})
  end

  test "IPv6" do
    assert {:parameterized, {Ch, :ipv6}} = type = Ecto.ParameterizedType.init(Ch, type: "IPv6")

    assert Ecto.Type.type(type) == :any
    assert Ecto.Type.format(type) == "#Ch<IPv6>"

    assert {:ok, {0, 0, 0, 0, 0, 0, 0, 1}} = Ecto.Type.cast(type, "::1")
    assert {:ok, {0, 0, 0, 0, 0, 0, 0, 1}} = Ecto.Type.cast(type, ~c"::1")
    assert {:ok, {0, 0, 0, 0, 0, 0, 0, 1}} = Ecto.Type.cast(type, {0, 0, 0, 0, 0, 0, 0, 1})
    assert {:ok, nil} = Ecto.Type.cast(type, nil)

    assert {:ok, {0, 0, 0, 0, 0, 65535, 32512, 1}} = Ecto.Type.cast(type, "127.0.0.1")
    assert {:ok, {0, 0, 0, 0, 0, 65535, 32512, 1}} = Ecto.Type.cast(type, ~c"127.0.0.1")

    assert :error = Ecto.Type.cast(type, "abcd")
    assert :error = Ecto.Type.cast(type, ~c"abcd")
    assert :error = Ecto.Type.cast(type, 1)

    assert {:ok, {0, 0, 0, 0, 0, 0, 0, 1}} = Ecto.Type.dump(type, {0, 0, 0, 0, 0, 0, 0, 1})
    assert {:ok, {0, 0, 0, 0, 0, 0, 0, 1}} = Ecto.Type.load(type, {0, 0, 0, 0, 0, 0, 0, 1})
  end

  for {encoded, arity, maximum, text} <- [
        {"IPv4", 4, 255, "1.1.1.1"},
        {"IPv6", 8, 65535, "1:1:1:1:1:1:1:1"}
      ] do
    test "#{encoded} tuple components must be integers in range" do
      type = Ecto.ParameterizedType.init(Ch, type: unquote(encoded))
      minimum = :erlang.make_tuple(unquote(arity), 0)
      maximum = :erlang.make_tuple(unquote(arity), unquote(maximum))

      assert {:ok, ^minimum} = Ecto.Type.cast(type, minimum)
      assert {:ok, ^maximum} = Ecto.Type.cast(type, maximum)

      for index <- 0..(unquote(arity) - 1),
          value <- [-1, unquote(maximum) + 1, 1.0, 1.5, "1", :invalid, nil] do
        assert :error = Ecto.Type.cast(type, put_elem(minimum, index, value))
      end
    end

    test "#{encoded} rejects tuples with wrong arities" do
      type = Ecto.ParameterizedType.init(Ch, type: unquote(encoded))

      for arity <- [0, unquote(arity) - 1, unquote(arity) + 1] do
        assert :error = Ecto.Type.cast(type, :erlang.make_tuple(arity, 0))
      end
    end

    test "#{encoded} nested casts validate tuple components" do
      encoded = unquote(encoded)
      address = :erlang.make_tuple(unquote(arity), 1)
      invalid = put_elem(address, 0, unquote(maximum) + 1)

      for {raw, wrap} <- [
            {"Nullable(#{encoded})", &Function.identity/1},
            {"LowCardinality(#{encoded})", &Function.identity/1},
            {"Array(Nullable(#{encoded}))", &[&1, nil]},
            {"Tuple(#{encoded})", &{&1}},
            {"Map(String, #{encoded})", &%{"address" => &1}},
            {"Map(#{encoded}, String)", &%{&1 => "address"}}
          ] do
        type = Ecto.ParameterizedType.init(Ch, type: raw)
        expected = wrap.(address)

        assert {:ok, ^expected} = Ecto.Type.cast(type, wrap.(address))
        assert {:ok, ^expected} = Ecto.Type.cast(type, wrap.(unquote(text)))
        assert {:ok, ^expected} = Ecto.Type.cast(type, wrap.(to_charlist(unquote(text))))
        assert {:ok, nil} = Ecto.Type.cast(type, nil)
        assert :error = Ecto.Type.cast(type, wrap.(invalid))
      end
    end
  end

  test "Point" do
    assert {:parameterized, {Ch, :point}} = type = Ecto.ParameterizedType.init(Ch, type: "Point")

    assert Ecto.Type.type(type) == :any
    assert Ecto.Type.format(type) == "#Ch<Point>"

    assert {:ok, {10, 10}} == Ecto.Type.cast(type, {10, 10})
    assert {:ok, {11.2, 23.4}} == Ecto.Type.cast(type, {11.2, 23.4})
    assert {:ok, nil} == Ecto.Type.cast(type, nil)

    assert :error = Ecto.Type.cast(type, %{x: 10, y: 10})
    assert :error = Ecto.Type.cast(type, {"10", "10"})
    assert :error = Ecto.Type.cast(type, "(10,10)")

    assert {:ok, {10, 10}} == Ecto.Type.dump(type, {10, 10})
    assert {:ok, {10, 10}} == Ecto.Type.load(type, {10, 10})
  end

  test "Ring" do
    assert {:parameterized, {Ch, :ring}} = type = Ecto.ParameterizedType.init(Ch, type: "Ring")

    assert Ecto.Type.type(type) == {:array, :any}
    assert Ecto.Type.format(type) == "#Ch<Ring>"

    ring = [{0, 0}, {10, 0}, {10, 10}, {0, 10}]
    assert {:ok, ring} == Ecto.Type.cast(type, ring)
    assert {:ok, ring} == Ecto.Type.dump(type, ring)
    assert {:ok, ring} == Ecto.Type.load(type, ring)
  end

  test "Polygon" do
    assert {:parameterized, {Ch, :polygon}} =
             type = Ecto.ParameterizedType.init(Ch, type: "Polygon")

    assert Ecto.Type.type(type) == {:array, {:array, :any}}
    assert Ecto.Type.format(type) == "#Ch<Polygon>"

    polygon = [
      [{20, 20}, {50, 20}, {50, 50}, {20, 50}],
      [{30, 30}, {50, 50}, {50, 30}]
    ]

    assert {:ok, polygon} == Ecto.Type.cast(type, polygon)
    assert {:ok, polygon} == Ecto.Type.dump(type, polygon)
    assert {:ok, polygon} == Ecto.Type.load(type, polygon)
  end

  test "MultiPolygon" do
    assert {:parameterized, {Ch, :multipolygon}} =
             type = Ecto.ParameterizedType.init(Ch, type: "MultiPolygon")

    assert Ecto.Type.type(type) == {:array, {:array, {:array, :any}}}
    assert Ecto.Type.format(type) == "#Ch<MultiPolygon>"

    multipolygon = [
      [[{0, 0}, {10, 0}, {10, 10}, {0, 10}]],
      [[{20, 20}, {50, 20}, {50, 50}, {20, 50}], [{30, 30}, {50, 50}, {50, 30}]]
    ]

    assert {:ok, multipolygon} == Ecto.Type.cast(type, multipolygon)
    assert {:ok, multipolygon} == Ecto.Type.dump(type, multipolygon)
    assert {:ok, multipolygon} == Ecto.Type.load(type, multipolygon)
  end

  test "Decimal(18, 4)" do
    assert {:parameterized, {Ch, {:decimal, 18, 4}}} =
             type = Ecto.ParameterizedType.init(Ch, type: unquote("Decimal(18, 4)"))

    assert Ecto.Type.type(type) == :decimal
    assert Ecto.Type.format(type) == "#Ch<Decimal(18, 4)>"

    assert {:ok, %Decimal{}} = Ecto.Type.cast(type, 1.0)
    assert {:ok, %Decimal{}} = Ecto.Type.dump(type, Decimal.new("1.0"))
    assert {:ok, %Decimal{}} = Ecto.Type.load(type, Decimal.new("1.0"))
  end

  for size <- [32, 64, 128, 256] do
    test "Decimal#{size}(4)" do
      assert {:parameterized, {Ch, {unquote(:"decimal#{size}"), 4}}} =
               type = Ecto.ParameterizedType.init(Ch, type: unquote("Decimal#{size}(4)"))

      precision =
        case unquote(size) do
          32 -> 9
          64 -> 18
          128 -> 38
          256 -> 76
        end

      assert Ecto.Type.type(type) == :decimal
      assert Ecto.Type.format(type) == "#Ch<Decimal(#{precision}, 4)>"

      assert {:ok, %Decimal{}} = Ecto.Type.cast(type, 1.0)
      assert {:ok, %Decimal{}} = Ecto.Type.dump(type, Decimal.new("1.0"))
      assert {:ok, %Decimal{}} = Ecto.Type.load(type, Decimal.new("1.0"))
    end
  end

  test "JSON with options" do
    assert {:parameterized, {Ch, {:json, [typed_paths: [{"a.b", :u32}], skip_paths: ["x"]]}}} =
             type = Ecto.ParameterizedType.init(Ch, type: "JSON(a.b UInt32, SKIP x)")

    assert Ecto.Type.type(type) == :map
    assert Ecto.Type.format(type) == "#Ch<JSON(`a.b` UInt32, SKIP x)>"
    assert {:ok, %{"a" => 1}} = Ecto.Type.cast(type, %{"a" => 1})
  end
end
