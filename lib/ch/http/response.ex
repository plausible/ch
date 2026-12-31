defmodule Ch.HTTP.Response do
  @moduledoc false

  alias Ch.HTTP.Decompression
  alias Ch.RowBinary

  # Only requests started by Ch.HTTP participate. Other requests can share
  # the same Mint connection without having their events rewritten.
  def register(conn, ref, decode?) do
    responses = Mint.HTTP.get_private(conn, __MODULE__, %{})
    Mint.HTTP.put_private(conn, __MODULE__, Map.put(responses, ref, {:waiting, decode?}))
  end

  def stream(conn, events) do
    responses = Mint.HTTP.get_private(conn, __MODULE__, %{})
    {events, responses} = Enum.flat_map_reduce(events, responses, &handle/2)

    conn =
      if map_size(responses) == 0 do
        Mint.HTTP.delete_private(conn, __MODULE__)
      else
        Mint.HTTP.put_private(conn, __MODULE__, responses)
      end

    {conn, events}
  end

  def close(conn) do
    Enum.each(Mint.HTTP.get_private(conn, __MODULE__, %{}), fn {_, state} ->
      close_decoder(state)
    end)

    Mint.HTTP.delete_private(conn, __MODULE__)
  end

  defp handle(event, responses) do
    ref = elem(event, 1)

    case responses do
      %{^ref => state} ->
        case advance(state, event, ref) do
          {events, :done} ->
            close_decoder(state)
            {events, Map.delete(responses, ref)}

          {events, next} ->
            {events, Map.put(responses, ref, next)}
        end

      _ ->
        {[event], responses}
    end
  end

  defp advance(state, event, ref) do
    process(state, event)
  rescue
    error ->
      # The HTTP response can still have bytes in flight. Drain them without
      # producing a second terminal event for this request.
      if elem(event, 0) == :done do
        {[{:error, ref, error}], :done}
      else
        close_decoder(state)
        {[{:error, ref, error}], :discard}
      end
  end

  defp process(:discard, event) when elem(event, 0) in [:done, :error], do: {[], :done}
  defp process(:discard, _event), do: {[], :discard}
  defp process(_state, {:error, _, _} = event), do: {[event], :done}

  # Informational responses pass through until the final status arrives.
  defp process({:waiting, decode?}, {:status, _, status} = event) when status >= 200 do
    {[event], {:status, status, decode?}}
  end

  defp process({:status, 200, decode?}, {:headers, _, headers} = event) do
    if decode? and header(headers, "x-clickhouse-format") == "RowBinaryWithNamesAndTypes" do
      decoder =
        case header(headers, "content-encoding") do
          encoding when encoding in [nil, "identity"] -> nil
          encoding -> Decompression.open(encoding)
        end

      {[event], {:binary, decoder, :empty}}
    else
      # Raw response events no longer need a decoder.
      {[event], :done}
    end
  end

  defp process({:status, status, _}, {:headers, _, headers} = event) do
    {[event], {:error_body, status, headers, []}}
  end

  defp process({:error_body, status, headers, chunks}, {:headers, _, trailers} = event) do
    {[event], {:error_body, status, headers ++ trailers, chunks}}
  end

  defp process({:error_body, status, headers, chunks}, {:data, _, data}) do
    {[], {:error_body, status, headers, [data | chunks]}}
  end

  defp process({:error_body, status, headers, chunks}, {:done, ref}) do
    {:error, error} = Ch.Result.decode(status, headers, Enum.reverse(chunks), false)
    {[{:error, ref, error}], :done}
  end

  defp process({:binary, decoder, state}, {:data, ref, data}) do
    bytes = if decoder, do: Decompression.feed(decoder, data), else: data
    state = if state == :empty, do: {:header, "", nil}, else: state
    {events, state} = decode(state, ref, bytes)
    {events, {:binary, decoder, state}}
  end

  # A successful INSERT or DDL response can be empty even when the
  # server includes format and content-encoding headers.
  defp process({:binary, _, :empty}, {:done, _} = done), do: {[done], :done}

  defp process({:binary, decoder, state}, {:done, ref} = done) do
    bytes = if decoder, do: Decompression.finish(decoder), else: ""
    {events, state} = decode(state, ref, bytes)

    terminal =
      case state do
        {:header, "", nil} ->
          done

        {:header, _, _} ->
          {:error, ref, ArgumentError.exception("incomplete RowBinaryWithNamesAndTypes header")}

        {:rows, _, "", nil} ->
          done

        {:rows, _, _, _} ->
          {:error, ref, ArgumentError.exception("incomplete RowBinary row")}
      end

    {events ++ [terminal], :done}
  end

  defp process(_, {:done, _} = event), do: {[event], :done}
  defp process(state, event), do: {[event], state}

  defp decode(state, _, ""), do: {[], state}

  defp decode({:header, buffer, continuation}, ref, data) do
    case RowBinary.decode_header_continue(buffer <> data, continuation) do
      {:more, rest, continuation} ->
        {[], {:header, rest, continuation}}

      {:ok, names, types, rest} ->
        schema = RowBinary.decoding_types(types)

        schema = if Enum.all?(schema, &zero_width?/1), do: :zero_width, else: schema

        {events, state} = decode({:rows, schema, "", nil}, ref, rest)
        {[{:columns, ref, names, types} | events], state}
    end
  end

  defp decode({:rows, :zero_width, _, _}, _, _) do
    raise ArgumentError, "RowBinary schema consumes no bytes"
  end

  defp decode({:rows, types, buffer, continuation}, ref, data) do
    {rows, rest, continuation} =
      RowBinary.decode_rows_continue(buffer <> data, types, continuation)

    events = if rows == [], do: [], else: [{:rows, ref, rows}]
    {events, {:rows, types, rest, continuation}}
  end

  defp zero_width?(:nothing), do: true
  defp zero_width?({:fixed_string, 0}), do: true
  defp zero_width?({:tuple, types}), do: Enum.all?(types, &zero_width?/1)
  defp zero_width?(_), do: false

  defp header(headers, name), do: :proplists.get_value(name, headers, nil)
  defp close_decoder({:binary, decoder, _}) when decoder != nil, do: Decompression.close(decoder)
  defp close_decoder(_), do: :ok
end
