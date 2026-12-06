# The sidebar program of Chapter 8, written against the documented Supervisor,
# GenServer and Port APIs. It has not been run yet.
defmodule AgentWorker do
  use GenServer

  def start_link(name), do: GenServer.start_link(__MODULE__, name, name: name)
  def run(name, task), do: GenServer.call(name, {:run, task}, 120_000)

  @impl true
  def init(name) do
    python = System.find_executable("python3")
    args = ["worker.py", Atom.to_string(name)]
    port = Port.open({:spawn_executable, python},
      [:binary, :exit_status, packet: 4, args: args])
    {:ok, %{port: port, caller: nil}}
  end

  @impl true
  def handle_call({:run, task}, from, state) do
    Port.command(state.port, task)
    {:noreply, %{state | caller: from}}
  end

  @impl true
  def handle_info({port, {:data, reply}}, %{port: port} = state) do
    GenServer.reply(state.caller, reply)
    {:noreply, %{state | caller: nil}}
  end

  def handle_info({port, {:exit_status, status}}, %{port: port} = state) do
    {:stop, {:worker_exited, status}, state}
  end
end

children = [
  Supervisor.child_spec({AgentWorker, :coder}, id: :coder),
  Supervisor.child_spec({AgentWorker, :reviewer}, id: :reviewer)
]

Supervisor.start_link(children,
  strategy: :one_for_one, max_restarts: 3, max_seconds: 5)
AgentWorker.run(:coder, "fix the missing null check in auth.py")
