defmodule LogRows do
  alias Logflare.Mapper

  @attrs {:map, :string, :string}
  # The mapper returns nanoseconds as an integer. DateTime64(9) stores these as Int64.
  @types [
    :uuid,
    :string,
    :string,
    :string,
    :string,
    :string,
    :u8,
    :string,
    :u8,
    :string,
    :string,
    :string,
    :string,
    :string,
    :string,
    @attrs,
    @attrs,
    @attrs,
    :uuid,
    {:nullable, {:datetime64, 6}},
    :i64
  ]

  def project(e) do
    b = e.body

    [
      e.id,
      Atom.to_string(e.source_uuid),
      e.source_name,
      b["project"],
      b["trace_id"],
      b["span_id"],
      b["trace_flags"],
      b["severity_text"],
      b["severity_number"],
      b["service_name"],
      b["event_message"],
      b["scope_name"],
      b["scope_version"],
      b["scope_schema_url"],
      b["resource_schema_url"],
      b["resource_attributes"],
      b["scope_attributes"],
      b["log_attributes"],
      b["mapping_config_id"],
      e.ingested_at,
      b["timestamp"]
    ]
  end

  def mapped(event, compiled, id) do
    body = Mapper.map(event.body, compiled)

    body =
      case body["severity_number_alt"] do
        n when n in 1..24 -> %{body | "severity_number" => n}
        _ -> body
      end

    %{event | body: Map.put(body, "mapping_config_id", id)}
  end

  def types, do: @types
end
