defmodule Ch.Connection.Options do
  @moduledoc false

  @ch_options ~w(database username password settings timeout scheme hostname port transport_opts url)a
  # DBConnection.available_start_options/0 omits these options used by its pools.
  @pool_options ~w(debug max_lifetime shutdown spawn_opt)a
  @ownership_options ~w(label ownership_log ownership_mode ownership_timeout post_checkout pre_checkin)a
  # Ecto SQL forwards these Repo options through ecto_ch to Ch.child_spec/1.
  @repo_options ~w(
    adapter dump_path label log log_migrations_sql log_migrator_sql log_stacktrace_mfa
    migration_cast_version_column migration_default_prefix migration_foreign_key migration_lock
    migration_primary_key migration_repo migration_source migration_timestamps otp_app priv repo
    stacktrace start_apps_before_migration telemetry_prefix
  )a

  @endpoint_schema NimbleOptions.new!(
                     port: [type: {:or, [nil, {:in, 1..65535}]}, redact: true],
                     url: [type: {:custom, __MODULE__, :parse_url, []}]
                   )

  def validate_start!(opts) do
    unless Keyword.keyword?(opts) do
      raise ArgumentError, "expected Ch startup options to be a keyword list"
    end

    validate_keys!(opts)

    # The callback can replace options before they are used by the connection.
    if is_nil(opts[:configure]), do: normalize!(opts)

    :ok
  end

  def normalize!(opts) do
    endpoint_opts = validate!(Keyword.take(opts, [:port, :url]), @endpoint_schema)

    case endpoint_opts[:url] do
      nil ->
        opts

      %URI{scheme: scheme, host: host, port: port} ->
        Keyword.merge(opts,
          scheme: opts[:scheme] || scheme,
          hostname: opts[:hostname] || host,
          port: endpoint_opts[:port] || port
        )
    end
  end

  defp validate_keys!(opts) do
    allowed = @ch_options ++ @pool_options ++ DBConnection.available_start_options()

    allowed =
      if opts[:pool] == DBConnection.Ownership, do: allowed ++ @ownership_options, else: allowed

    allowed = if opts[:repo], do: allowed ++ @repo_options, else: allowed
    schema = allowed |> Enum.uniq() |> Enum.map(&{&1, [type: :any]})
    validate!(opts, schema)
  end

  defp validate!(opts, schema) do
    # Validate the first occurrence of each key, as Keyword.get/2 does.
    case NimbleOptions.validate(Enum.uniq_by(opts, &elem(&1, 0)), schema) do
      {:ok, validated} -> validated
      {:error, error} -> raise ArgumentError, Exception.message(error)
    end
  end

  @doc false
  def parse_url(nil), do: {:ok, nil}

  def parse_url(url) do
    with true <- is_binary(url) and String.valid?(url),
         {:ok,
          %URI{
            scheme: scheme,
            host: host,
            port: port,
            path: path,
            userinfo: nil,
            query: nil,
            fragment: nil
          } = uri}
         when scheme in ["http", "https"] and is_binary(host) and host != "" and
                is_integer(port) and port in 1..65535 and path in [nil, "/"] <- URI.new(url) do
      {:ok, uri}
    else
      _ ->
        {:error,
         "expected an HTTP or HTTPS scheme, a host, an optional port, and an optional trailing slash"}
    end
  end
end
