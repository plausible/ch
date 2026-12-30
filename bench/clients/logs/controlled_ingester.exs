# The only behavioural change to Logflare's sender is its Content-Encoding header.
# Keep the original module loaded for the unchanged gzip path.
source = File.read!("logflare/ingester.ex")
head = ~s([{"content-type", "application/octet-stream"}, {"content-encoding", "gzip"}])

replacement =
  ~S|[{"content-type", "application/octet-stream"}] ++ Keyword.fetch!(connection_opts, :bench_headers)|

[before, after_header] = String.split(source, head)

(before <> replacement <> after_header)
|> String.replace(
  "defmodule Logflare.Backends.Adaptor.ClickHouseAdaptor.Ingester do",
  "defmodule Logflare.Bench.ControlledIngester do"
)
|> Code.compile_string()
