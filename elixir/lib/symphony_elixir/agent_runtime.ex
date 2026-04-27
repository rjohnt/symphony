defmodule SymphonyElixir.AgentRuntime do
  @moduledoc """
  Behaviour and dispatcher for pluggable agent runtimes (Codex, Claude Code).

  An adapter implements `start_session/2`, `run_turn/4`, and `stop_session/1`
  with the same shape as `SymphonyElixir.Codex.AppServer`. Adapters must emit
  `on_message` events using the same names and field shape as the Codex
  adapter (`:session_started`, `:turn_completed`, `:turn_failed`, etc.) so the
  orchestrator and dashboard can consume them without runtime-specific
  branching.

  Selection is driven by `agent.runtime` in `WORKFLOW.md` (defaults to
  `"codex"`), and can be overridden globally with the `SYMPHONY_AGENT_RUNTIME`
  env var so a single switch can flip every project at once.
  """

  alias SymphonyElixir.Config

  @type session :: map()
  @type on_message :: (map() -> any())

  @callback start_session(workspace :: Path.t(), opts :: keyword()) ::
              {:ok, session()} | {:error, term()}
  @callback run_turn(session(), prompt :: String.t(), issue :: map(), opts :: keyword()) ::
              {:ok, map()} | {:error, term()}
  @callback stop_session(session()) :: :ok

  @env_var "SYMPHONY_AGENT_RUNTIME"

  @doc """
  Returns the adapter module for the runtime selected by the env override or
  current `WORKFLOW.md`. Falls back to Codex on any unknown value.
  """
  @spec selected() :: module()
  def selected do
    runtime =
      case System.get_env(@env_var) do
        value when is_binary(value) and value != "" -> value
        _ -> Config.settings!().agent.runtime || "codex"
      end

    for_runtime(runtime)
  end

  @spec for_runtime(String.t()) :: module()
  def for_runtime("codex"), do: SymphonyElixir.Codex.AppServer
  def for_runtime("claude_code"), do: SymphonyElixir.ClaudeCode.AppServer
  def for_runtime(_), do: SymphonyElixir.Codex.AppServer
end
