defmodule Comparison.MixProject do
  use Mix.Project

  def project do
    [
      app: :comparison,
      version: "0.1.0",
      deps: [
        {:ch, path: "../.."},
        {:natch, path: "natch"},
        {:pillar, "== 0.40.0"}
      ]
    ]
  end
end
