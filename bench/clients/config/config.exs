import Config

# Build the NIF from the benchmark revision, even if a release binary exists.
config :elixir_make, :force_build, natch: true
