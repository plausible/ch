Code.require_file("../extra.exs", __DIR__)

# Cargo builds the original cdylib. Only the loader replaces the Rustler Mix integration.
defmodule Logflare.Mapper.Native do
  @on_load :load
  def load, do: :erlang.load_nif(~c"_build/logsrc/mapper_ex", 0)
  def compile_mapping(_config), do: :erlang.nif_error(:nif_not_loaded)
  def map(_doc, _ref, _opts), do: :erlang.nif_error(:nif_not_loaded)
end

src = "_build/logsrc"

for name <- ~w(mapping_config/pick_entry mapping_config/infer_condition
              mapping_config/infer_rule mapping_config/field_config mapping_config/output_format
              mapping_config otel_defaults output_context) do
  Code.require_file("lib/logflare/mapper/#{name}.ex", src)
end

Code.require_file("lib/logflare/mapper.ex", src)
# The upstream fixture also exposes unrelated queue tests.
previous = Code.compiler_options(no_warn_undefined: [Logflare.Backends.IngestEventQueue])
Code.require_file("bench/support/clickhouse_pipeline_bench_data.exs", src)
Code.compiler_options(previous)

# The only application queue call on this benchmark path is its ETS lookup.
defmodule Logflare.Backends.IngestEventQueue do
  def lookup_event(tid, id), do: :ets.lookup_element(tid, id, 2, nil)
end

# Load the upstream processor benchmark module without its standalone CLI.
path = Path.join(src, "bench/clickhouse_processor_rowbinary.exs")
{:__block__, _, forms} = path |> File.read!() |> Code.string_to_quoted!()
[processor] = for {:defmodule, _, _} = form <- forms, do: form
Code.compile_quoted(processor, path)
