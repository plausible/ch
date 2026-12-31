defmodule Ch.CompressionTest do
  use ExUnit.Case, async: true

  setup do
    {:ok, pool: start_supervised!({Ch, database: Ch.Test.database()})}
  end

  test "decodes gzip responses and preserves the column types", %{pool: pool} do
    assert %Ch.Result{columns: ["n"], types: ["UInt64"], rows: [[0], [1]], headers: headers} =
             Ch.query!(pool, "SELECT number AS n FROM numbers(2)", %{},
               headers: [{"Accept-Encoding", "gzip"}],
               settings: [enable_http_compression: 1]
             )

    assert {"content-encoding", "gzip"} in headers
  end

  @tag skip: not Code.ensure_loaded?(:zstd)
  test "automatically decompresses ZSTD error responses", %{pool: pool} do
    assert {:error, %Ch.Error{message: message}} =
             Ch.query(pool, "SELECT missing_column", %{},
               headers: [{"accept-encoding", "zstd"}],
               settings: %{"enable_http_compression" => 1}
             )

    assert message =~ "UNKNOWN_IDENTIFIER"
    refute message =~ <<0x28, 0xB5, 0x2F, 0xFD>>
  end

  test "automatically decompresses GZIP error responses", %{pool: pool} do
    assert {:error, %Ch.Error{message: message}} =
             Ch.query(pool, "SELECT missing_column", %{},
               headers: [{"accept-encoding", "gzip"}],
               settings: %{"enable_http_compression" => 1}
             )

    assert message =~ "UNKNOWN_IDENTIFIER"
    refute message =~ <<0x1F, 0x8B>>
  end

  if Code.ensure_loaded?(:zstd) do
    test "can send ZSTD compressed RowBinaryWithNamesAndTypes payloads", %{pool: pool} do
      Ch.Test.query(
        "CREATE TABLE compression_test_zstd_payload(id UInt8, name String) ENGINE Memory"
      )

      on_exit(fn -> Ch.Test.query("DROP TABLE compression_test_zstd_payload") end)

      names = ["id", "name"]
      types = ["UInt8", "String"]
      rows = [[1, "one"], [2, "two"]]

      payload =
        :zstd.compress([
          "INSERT INTO compression_test_zstd_payload FORMAT RowBinaryWithNamesAndTypes\n",
          Ch.RowBinary.encode_names_and_types(names, types),
          Ch.RowBinary.encode_rows(rows, types)
        ])

      assert %Ch.Result{columns: nil, rows: nil, data: []} =
               Ch.query!(pool, payload, %{}, headers: [{"content-encoding", "zstd"}])

      assert Ch.query!(pool, "SELECT * FROM compression_test_zstd_payload ORDER BY id").rows ==
               rows

      assert Ch.query!(pool, "SELECT * FROM compression_test_zstd_payload ORDER BY id", %{},
               headers: [{"accept-encoding", "zstd"}],
               settings: %{"enable_http_compression" => 1}
             ).rows == rows
    end
  end
end
