defmodule SymphonyElixir.ClaudeCode.AppServer do
  @moduledoc """
  Agent runtime adapter that drives a Claude Code (`claude`) CLI session.

  Spawns one `claude` process per Symphony turn in the issue workspace,
  pipes the prompt to stdin, and parses the `--output-format stream-json`
  events on stdout. Events are translated into the same shape the Codex
  adapter emits (`:session_started`, `:turn_completed`, `:turn_failed`,
  `:tool_call_completed`, ...) so the orchestrator and dashboard consume
  them without runtime-specific branching.

  Across Symphony turns, the prior `session_id` is captured and re-used
  via `--resume`, giving conversational continuity within a single Linear
  issue's run while keeping the per-turn process model simple.

  v1 limitations: SSH workers are not supported; runs always execute on
  the local host.
  """

  @behaviour SymphonyElixir.AgentRuntime

  require Logger
  alias SymphonyElixir.{Config, PathSafety}

  @port_line_bytes 1_048_576
  @max_stream_log_bytes 1_000

  @type session :: %{
          workspace: Path.t(),
          worker_host: String.t() | nil,
          state_pid: pid()
        }

  @impl true
  @spec start_session(Path.t(), keyword()) :: {:ok, session()} | {:error, term()}
  def start_session(workspace, opts \\ []) do
    worker_host = Keyword.get(opts, :worker_host)

    with :ok <- check_local_only(worker_host),
         {:ok, expanded_workspace} <- validate_workspace_cwd(workspace),
         {:ok, state_pid} <- start_state_agent() do
      {:ok,
       %{
         workspace: expanded_workspace,
         worker_host: nil,
         state_pid: state_pid
       }}
    end
  end

  @impl true
  @spec stop_session(session()) :: :ok
  def stop_session(%{state_pid: state_pid}) when is_pid(state_pid) do
    if Process.alive?(state_pid) do
      try do
        Agent.stop(state_pid, :normal, 1_000)
      catch
        :exit, _ -> :ok
      end
    end

    :ok
  end

  def stop_session(_session), do: :ok

  @impl true
  @spec run_turn(session(), String.t(), map(), keyword()) :: {:ok, map()} | {:error, term()}
  def run_turn(%{workspace: workspace, state_pid: state_pid}, prompt, issue, opts \\ []) do
    on_message = Keyword.get(opts, :on_message, fn _ -> :ok end)
    settings = Config.settings!().claude_code
    resume_session_id = Agent.get(state_pid, & &1.resume_session_id)

    with {:ok, prompt_path} <- write_prompt_file(prompt) do
      try do
        case start_port(workspace, settings.command, resume_session_id, prompt_path) do
          {:ok, port} ->
            port_pid = port_os_pid(port)

            try do
              await_turn(port, port_pid, on_message, issue, settings.turn_timeout_ms, state_pid)
            after
              stop_port(port)
            end

          {:error, reason} ->
            emit_event(on_message, :startup_failed, %{reason: reason}, %{})
            {:error, reason}
        end
      after
        File.rm(prompt_path)
      end
    end
  end

  defp write_prompt_file(prompt) when is_binary(prompt) do
    filename =
      "symphony-claude-prompt-" <>
        Integer.to_string(System.system_time(:nanosecond)) <>
        "-" <>
        Integer.to_string(:erlang.unique_integer([:positive])) <>
        ".txt"

    path = Path.join(System.tmp_dir!(), filename)

    case File.write(path, prompt) do
      :ok -> {:ok, path}
      {:error, reason} -> {:error, {:claude_prompt_write_failed, reason}}
    end
  end

  defp start_state_agent do
    case Agent.start_link(fn -> %{resume_session_id: nil} end) do
      {:ok, pid} -> {:ok, pid}
      {:error, reason} -> {:error, {:claude_state_agent_failed, reason}}
    end
  end

  defp check_local_only(nil), do: :ok

  defp check_local_only(worker_host) when is_binary(worker_host) do
    {:error, {:claude_code_runtime, :ssh_worker_unsupported, worker_host}}
  end

  defp validate_workspace_cwd(workspace) when is_binary(workspace) do
    expanded_workspace = Path.expand(workspace)
    expanded_root = Path.expand(Config.settings!().workspace.root)
    expanded_root_prefix = expanded_root <> "/"

    with {:ok, canonical_workspace} <- PathSafety.canonicalize(expanded_workspace),
         {:ok, canonical_root} <- PathSafety.canonicalize(expanded_root) do
      canonical_root_prefix = canonical_root <> "/"

      cond do
        canonical_workspace == canonical_root ->
          {:error, {:invalid_workspace_cwd, :workspace_root, canonical_workspace}}

        String.starts_with?(canonical_workspace <> "/", canonical_root_prefix) ->
          {:ok, canonical_workspace}

        String.starts_with?(expanded_workspace <> "/", expanded_root_prefix) ->
          {:error, {:invalid_workspace_cwd, :symlink_escape, expanded_workspace, canonical_root}}

        true ->
          {:error, {:invalid_workspace_cwd, :outside_workspace_root, canonical_workspace, canonical_root}}
      end
    else
      {:error, {:path_canonicalize_failed, path, reason}} ->
        {:error, {:invalid_workspace_cwd, :path_unreadable, path, reason}}
    end
  end

  defp start_port(workspace, base_command, resume_session_id, prompt_path) do
    case System.find_executable("bash") do
      nil ->
        {:error, :bash_not_found}

      executable ->
        command = compose_command(base_command, resume_session_id, prompt_path)

        port =
          Port.open(
            {:spawn_executable, String.to_charlist(executable)},
            [
              :binary,
              :exit_status,
              :use_stdio,
              :stderr_to_stdout,
              args: [~c"-lc", String.to_charlist(command)],
              cd: String.to_charlist(workspace),
              line: @port_line_bytes
            ]
          )

        {:ok, port}
    end
  end

  defp compose_command(base_command, resume_session_id, prompt_path) do
    resume_part =
      case resume_session_id do
        id when is_binary(id) and id != "" -> " --resume " <> shell_escape(id)
        _ -> ""
      end

    base_command <> resume_part <> " < " <> shell_escape(prompt_path)
  end

  defp await_turn(port, port_pid, on_message, issue, timeout_ms, state_pid) do
    base_metadata = port_metadata(port_pid)
    issue_metadata = base_metadata |> Map.put(:issue_identifier, Map.get(issue, :identifier))

    receive_loop(port, port_pid, on_message, issue_metadata, timeout_ms, "", state_pid)
  end

  defp receive_loop(port, port_pid, on_message, metadata, timeout_ms, pending_line, state_pid) do
    receive do
      {^port, {:data, {:eol, chunk}}} ->
        line = pending_line <> to_string(chunk)
        handle_line(port, port_pid, on_message, metadata, timeout_ms, line, state_pid)

      {^port, {:data, {:noeol, chunk}}} ->
        receive_loop(
          port,
          port_pid,
          on_message,
          metadata,
          timeout_ms,
          pending_line <> to_string(chunk),
          state_pid
        )

      {^port, {:exit_status, 0}} ->
        {:error, {:claude_exited_without_result, 0}}

      {^port, {:exit_status, status}} ->
        {:error, {:claude_exit_status, status}}
    after
      timeout_ms ->
        {:error, :turn_timeout}
    end
  end

  defp handle_line(port, port_pid, on_message, metadata, timeout_ms, line, state_pid) do
    trimmed = String.trim(line)

    cond do
      trimmed == "" ->
        receive_loop(port, port_pid, on_message, metadata, timeout_ms, "", state_pid)

      true ->
        case Jason.decode(trimmed) do
          {:ok, %{"type" => type} = payload} ->
            metadata = maybe_update_metadata(metadata, payload)
            maybe_persist_session_id(state_pid, payload)
            handle_payload(type, payload, on_message, metadata)
            |> dispatch_after_payload(port, port_pid, on_message, metadata, timeout_ms, state_pid)

          {:ok, payload} ->
            emit_event(on_message, :other_message, %{payload: payload, raw: trimmed}, metadata)
            receive_loop(port, port_pid, on_message, metadata, timeout_ms, "", state_pid)

          {:error, _} ->
            log_non_json_line(trimmed)
            receive_loop(port, port_pid, on_message, metadata, timeout_ms, "", state_pid)
        end
    end
  end

  defp dispatch_after_payload(:continue, port, port_pid, on_message, metadata, timeout_ms, state_pid) do
    receive_loop(port, port_pid, on_message, metadata, timeout_ms, "", state_pid)
  end

  defp dispatch_after_payload({:done, result}, _port, _port_pid, _on_message, _metadata, _timeout_ms, _state_pid) do
    {:ok, result}
  end

  defp dispatch_after_payload({:error, reason}, _port, _port_pid, _on_message, _metadata, _timeout_ms, _state_pid) do
    {:error, reason}
  end

  defp handle_payload("system", %{"subtype" => "init"} = payload, on_message, metadata) do
    session_id = Map.get(payload, "session_id")

    emit_event(
      on_message,
      :session_started,
      %{
        session_id: session_id,
        thread_id: session_id,
        turn_id: session_id,
        payload: payload
      },
      metadata
    )

    :continue
  end

  defp handle_payload("assistant", payload, on_message, metadata) do
    usage_map = extract_usage(payload)

    metadata =
      if is_map(usage_map), do: Map.put(metadata, :usage, usage_map), else: metadata

    emit_event(on_message, :notification, %{payload: payload, raw: payload}, metadata)
    :continue
  end

  defp handle_payload("user", payload, on_message, metadata) do
    if tool_result_message?(payload) do
      emit_event(on_message, :tool_call_completed, %{payload: payload, raw: payload}, metadata)
    else
      emit_event(on_message, :other_message, %{payload: payload, raw: payload}, metadata)
    end

    :continue
  end

  defp handle_payload("result", %{"subtype" => "success"} = payload, on_message, metadata) do
    usage_map = extract_usage(payload)
    session_id = Map.get(payload, "session_id")

    metadata =
      if is_map(usage_map), do: Map.put(metadata, :usage, usage_map), else: metadata

    emit_event(
      on_message,
      :turn_completed,
      %{
        payload: payload,
        raw: payload,
        details: payload
      },
      metadata
    )

    {:done,
     %{
       result: :turn_completed,
       session_id: session_id,
       thread_id: session_id,
       turn_id: session_id,
       usage: usage_map
     }}
  end

  defp handle_payload("result", %{"subtype" => subtype} = payload, on_message, metadata)
       when is_binary(subtype) do
    emit_event(
      on_message,
      :turn_failed,
      %{payload: payload, raw: payload, details: payload},
      metadata
    )

    {:error, {:turn_failed, payload}}
  end

  defp handle_payload(_type, payload, on_message, metadata) do
    emit_event(on_message, :other_message, %{payload: payload, raw: payload}, metadata)
    :continue
  end

  defp tool_result_message?(payload) do
    case Map.get(payload, "message") do
      %{"content" => content} when is_list(content) ->
        Enum.any?(content, fn
          %{"type" => "tool_result"} -> true
          _ -> false
        end)

      _ ->
        false
    end
  end

  defp maybe_update_metadata(metadata, payload) do
    case Map.get(payload, "session_id") do
      session_id when is_binary(session_id) -> Map.put(metadata, :session_id, session_id)
      _ -> metadata
    end
  end

  defp maybe_persist_session_id(state_pid, %{"type" => "system", "subtype" => "init", "session_id" => session_id})
       when is_pid(state_pid) and is_binary(session_id) do
    Agent.update(state_pid, &Map.put(&1, :resume_session_id, session_id))
  end

  defp maybe_persist_session_id(_state_pid, _payload), do: :ok

  defp extract_usage(payload) when is_map(payload) do
    raw_usage =
      cond do
        is_map(Map.get(payload, "usage")) ->
          Map.get(payload, "usage")

        is_map(Map.get(payload, "message")) and is_map(Map.get(payload["message"], "usage")) ->
          payload["message"]["usage"]

        true ->
          nil
      end

    case raw_usage do
      nil ->
        nil

      %{} = usage ->
        normalize_usage(usage)
    end
  end

  defp extract_usage(_payload), do: nil

  defp normalize_usage(usage) when is_map(usage) do
    input = integer_value(Map.get(usage, "input_tokens"))
    output = integer_value(Map.get(usage, "output_tokens"))
    cache_creation = integer_value(Map.get(usage, "cache_creation_input_tokens"))
    cache_read = integer_value(Map.get(usage, "cache_read_input_tokens"))

    total =
      [input, output, cache_creation, cache_read]
      |> Enum.reduce(0, fn
        n, acc when is_integer(n) -> acc + n
        _, acc -> acc
      end)

    %{
      "input_tokens" => input || 0,
      "output_tokens" => output || 0,
      "total_tokens" => total
    }
  end

  defp integer_value(value) when is_integer(value), do: value
  defp integer_value(_), do: nil

  defp port_metadata(port_pid) when is_binary(port_pid) do
    %{codex_app_server_pid: port_pid}
  end

  defp port_metadata(_), do: %{}

  defp port_os_pid(port) do
    case :erlang.port_info(port, :os_pid) do
      {:os_pid, os_pid} -> Integer.to_string(os_pid)
      _ -> nil
    end
  end

  defp emit_event(on_message, event, details, metadata) when is_function(on_message, 1) do
    message =
      metadata
      |> Map.merge(details)
      |> Map.put(:event, event)
      |> Map.put(:timestamp, DateTime.utc_now())

    on_message.(message)
  end

  defp emit_event(_on_message, _event, _details, _metadata), do: :ok

  defp log_non_json_line(line) do
    text =
      line
      |> to_string()
      |> String.trim()
      |> String.slice(0, @max_stream_log_bytes)

    if text != "" do
      if String.match?(text, ~r/\b(error|warn|warning|failed|fatal|panic|exception)\b/i) do
        Logger.warning("Claude Code stream output: #{text}")
      else
        Logger.debug("Claude Code stream output: #{text}")
      end
    end
  end

  defp stop_port(port) when is_port(port) do
    case :erlang.port_info(port) do
      :undefined ->
        :ok

      _ ->
        try do
          Port.close(port)
          :ok
        rescue
          ArgumentError -> :ok
        end
    end
  end

  defp shell_escape(value) when is_binary(value) do
    "'" <> String.replace(value, "'", "'\"'\"'") <> "'"
  end
end
