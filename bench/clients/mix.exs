defmodule Comparison.MixProject do
  use Mix.Project

  def project do
    [
      app: :comparison,
      version: "0.1.0",
      deps: [
        {:ch, path: "../.."},
        {:natch, path: "natch"},
        {:pillar, "== 0.40.0"},
        {:req_ch, "== 0.2.0"},
        {:explorer, "~> 0.11"},
        {:typed_ecto_schema, "== 0.5.0"},
        {:finch, "== 0.25.0"}
      ]
    ]
  end
end
