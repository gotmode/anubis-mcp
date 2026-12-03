defmodule Anubis.Transport.StreamableHTTP do
  @moduledoc """
  A transport implementation that uses Streamable HTTP as specified in MCP 2025-03-26.

  This transport communicates with MCP servers via HTTP POST requests for sending messages
  and optionally uses Server-Sent Events (SSE) for receiving streaming responses.

  ## Usage

      # Start the transport with a base URL
      {:ok, transport} = Anubis.Transport.StreamableHTTP.start_link(
        client: client_pid,
        base_url: "http://localhost:8000",
        mcp_path: "/mcp"
      )

      # Send a message
      :ok = Anubis.Transport.StreamableHTTP.send_message(transport, encoded_message)

  ## Session Management

  The transport automatically handles MCP session IDs via the `mcp-session-id` header:
  - Extracts session ID from server responses
  - Includes session ID in subsequent requests
  - Maintains session state throughout the connection lifecycle
  - Handles session expiration (404 responses) by reinitializing

  ## Response Handling

  Based on the response status and content type:
  - 202 Accepted: Message acknowledged, no immediate response
  - 200 OK with application/json: Single JSON response forwarded to client
  - 200 OK with text/event-stream: SSE stream parsed and events forwarded to client
  - 404 Not Found: Session expired, triggers reinitialization

  ## SSE Support

  The transport can establish a separate GET connection for server-initiated messages.
  This allows the server to send requests and notifications without a client request.
  """

  @behaviour Anubis.Transport.Behaviour

  use GenServer
  use Anubis.Logging

  import Peri

  alias Anubis.HTTP
  alias Anubis.SSE
  alias Anubis.SSE.Event
  alias Anubis.Telemetry
  alias Anubis.Transport.Behaviour, as: Transport

  @type t :: GenServer.server()
  @type params_t :: Enumerable.t(option)

  @type http_state :: %{
          session_id: String.t() | nil,
          last_event_id: String.t() | nil
        }

  @impl Transport
  @spec transport_init(keyword()) :: {:ok, http_state()} | {:error, term()}
  def transport_init(opts \\ []) do
    {:ok,
     %{
       session_id: Keyword.get(opts, :session_id),
       last_event_id: Keyword.get(opts, :last_event_id)
     }}
  end

  @impl Transport
  @spec parse(binary() | map(), http_state()) ::
          {:ok, [map()], http_state()} | {:error, term()}
  def parse(raw, state) when is_binary(raw) do
    case JSON.decode(raw) do
      {:ok, %{} = message} ->
        {:ok, [message], state}

      {:ok, messages} when is_list(messages) ->
        if Enum.all?(messages, &is_map/1) do
          {:ok, messages, state}
        else
          {:error, :invalid_message}
        end

      {:error, _} ->
        {:error, :invalid_json}
    end
  end

  def parse(raw, state) when is_map(raw) do
    {:ok, [raw], state}
  end

  @impl Transport
  @spec encode(map(), http_state()) :: {:ok, binary(), http_state()} | {:error, term()}
  def encode(message, state) when is_map(message) do
    {:ok, JSON.encode!(message), state}
  rescue
    e ->
      {:error, {:encode_error, Exception.message(e)}}
  end

  @impl Transport
  @spec extract_metadata(term(), http_state()) :: map()
  def extract_metadata(headers, state) when is_list(headers) do
    session_id = find_header(headers, "mcp-session-id") || state.session_id

    %{
      transport: :streamable_http,
      session_id: session_id
    }
  end

  def extract_metadata(_raw_input, state) do
    %{
      transport: :streamable_http,
      session_id: state.session_id
    }
  end

  defp find_header(headers, name) do
    Enum.find_value(headers, fn
      {key, value} when is_binary(key) ->
        if String.downcase(key) == String.downcase(name), do: value

      _ ->
        nil
    end)
  end

  @typedoc """
  The options for the Streamable HTTP transport.

  - `:base_url` - The base URL of the MCP server (e.g. http://localhost:8000) (required).
  - `:mcp_path` - The MCP endpoint path (e.g. /mcp) (default "/mcp").
  - `:client` - The client to send the messages to.
  - `:headers` - The headers to send with the HTTP requests.
  - `:transport_opts` - The underlying HTTP transport options.
  - `:http_options` - The underlying HTTP client options.
  - `:enable_sse` - Whether to establish a GET connection for server-initiated messages (default false).
  - `:finch_name` - The name of the `Finch` pool to use for requests (default `Anubis.Finch`). You must start this pool yourself.
  """
  @type option ::
          {:name, GenServer.name()}
          | {:client, GenServer.server()}
          | {:base_url, String.t()}
          | {:mcp_path, String.t()}
          | {:headers, map()}
          | {:transport_opts, keyword}
          | {:http_options, Finch.request_opts()}
          | {:enable_sse, boolean()}
          | {:finch_name, Finch.name()}
          | GenServer.option()

  defschema(:options_schema, %{
    name: {{:custom, &Anubis.genserver_name/1}, {:default, __MODULE__}},
    client: {:required, Anubis.get_schema(:process_name)},
    base_url: {:required, {:string, {:transform, &URI.new!/1}}},
    mcp_path: {:string, {:default, "/mcp"}},
    headers: {:map, {:default, %{}}},
    transport_opts: {:any, {:default, []}},
    http_options: {:any, {:default, []}},
    enable_sse: {:boolean, {:default, false}},
    finch_name: {:atom, {:default, Anubis.Finch}}
  })

  @impl Transport
  @spec start_link(params_t) :: GenServer.on_start()
  def start_link(opts \\ []) do
    opts = options_schema!(opts)
    GenServer.start_link(__MODULE__, Map.new(opts), name: opts[:name])
  end

  @impl Transport
  def send_message(pid \\ __MODULE__, message, opts) when is_binary(message) do
    timeout = Keyword.get(opts, :timeout, 5000)
    GenServer.call(pid, {:send, message, timeout}, timeout)
  end

  @impl Transport
  def shutdown(pid \\ __MODULE__) do
    GenServer.cast(pid, :close_connection)
  end

  @impl Transport
  def supported_protocol_versions, do: ["2025-03-26", "2025-06-18", "2025-11-25"]

  @impl GenServer
  def init(opts) do
    state = %{
      client: opts.client,
      mcp_url: URI.append_path(opts.base_url, opts.mcp_path),
      headers: opts.headers,
      transport_opts: opts.transport_opts,
      http_options: opts.http_options,
      session_id: nil,
      protocol_version: nil,
      enable_sse: Map.get(opts, :enable_sse, false),
      finch_name: opts.finch_name,
      sse_task: nil,
      last_event_id: nil,
      tasks: start_task_supervisor(),
      posts: %{}
    }

    emit_telemetry(:init, state)
    {:ok, state, {:continue, :connect}}
  end

  @impl GenServer
  def handle_continue(:connect, state) do
    emit_telemetry(:connect, state)
    GenServer.cast(state.client, :initialize)
    new_state = maybe_start_sse_connection(state)
    {:noreply, new_state}
  end

  @impl GenServer
  def handle_call({:send, message, timeout}, from, state) do
    emit_telemetry(:send, state, %{message_size: byte_size(message)})

    Logging.transport_event("sending_http_request", %{
      url: URI.to_string(state.mcp_url),
      size: byte_size(message),
      timeout: timeout
    })

    if concurrent?(message, state) do
      task = Task.Supervisor.async_nolink(state.tasks, fn -> send_http_request(state, message, timeout) end)
      {:noreply, put_in(state.posts[task.ref], from)}
    else
      {reply, new_state} = state |> send_http_request(message, timeout) |> answer(state)
      {:reply, reply, new_state}
    end
  end

  @impl GenServer
  def handle_cast(:close_connection, state) do
    if state.session_id, do: delete_session(state)
    if state.sse_task, do: Process.exit(state.sse_task, :kill)

    {:stop, :normal, state}
  end

  @impl GenServer
  def handle_info({ref, result}, state) when is_map_key(state.posts, ref) do
    Process.demonitor(ref, [:flush])
    {from, posts} = Map.pop(state.posts, ref)
    {reply, new_state} = answer(result, %{state | posts: posts})
    GenServer.reply(from, reply)
    {:noreply, new_state}
  end

  def handle_info({:DOWN, ref, :process, _pid, reason}, state) when is_map_key(state.posts, ref) do
    {from, posts} = Map.pop(state.posts, ref)
    Logging.transport_event("http_request_crashed", %{reason: inspect(reason)}, level: :error)
    GenServer.reply(from, {:error, {:request_crashed, reason}})
    {:noreply, %{state | posts: posts}}
  end

  def handle_info({:sse_event, event}, state) do
    {:noreply, handle_sse_event(event, state)}
  end

  @impl GenServer
  def handle_info({:sse_closed, reason}, state) do
    Logging.transport_event("sse_connection_closed", %{reason: reason})
    new_state = maybe_start_sse_connection(%{state | sse_task: nil})
    {:noreply, new_state}
  end

  @impl GenServer
  def handle_info({:DOWN, _ref, :process, pid, reason}, state) when state.sse_task != nil do
    if pid == state.sse_task do
      Logging.transport_event("sse_task_down", %{reason: reason})
      new_state = maybe_start_sse_connection(%{state | sse_task: nil})
      {:noreply, new_state}
    else
      {:noreply, state}
    end
  end

  @impl GenServer
  def handle_info(msg, state) do
    Logging.transport_event("unexpected_message", %{message: msg})
    {:noreply, state}
  end

  @impl GenServer
  def terminate(reason, state) do
    if state.sse_task, do: Process.exit(state.sse_task, :kill)
    if state.session_id, do: delete_session(state)

    emit_telemetry(:terminate, state, %{reason: reason})
  end

  # Private functions

  defp send_http_request(state, message, timeout) do
    # Per the MCP Streamable HTTP spec, every POST MUST advertise both
    # application/json and text/event-stream so the server may reply with either
    # a single JSON response or an SSE stream. This includes the initialize
    # request, which is sent before a session exists. The session id is still
    # only attached once established via put_session_header/2 below.
    headers =
      state.headers
      |> Map.put("accept", "application/json, text/event-stream")
      |> Map.put("content-type", "application/json")
      |> put_session_header(state.session_id)
      |> put_protocol_version_header(state.protocol_version)

    # Set receive_timeout, ensuring it takes precedence over any default in http_options
    # Only pass valid Finch.request options (receive_timeout, pool_timeout, request_timeout)
    # transport_opts are for Finch pool config at startup, not for individual requests
    options = Keyword.put(state.http_options, :receive_timeout, timeout)

    url = URI.to_string(state.mcp_url)

    Logging.transport_event("http_request", %{
      method: :post,
      url: url,
      headers: headers,
      timeout: timeout
    })

    request = HTTP.build(:post, url, headers, message)

    request
    |> HTTP.follow_redirect(state.finch_name, options)
    |> case do
      {:ok, %{status: status} = response} when status in 200..299 ->
        {:ok, response}

      {:ok, %{status: status, body: body}} ->
        {:error, {:http_error, status, body}}

      {:error, reason} = error ->
        Logging.transport_event("http_request_failed", %{reason: reason}, level: :error)

        error
    end
  end

  # Until the server has answered initialize, sends go out one at a time, in
  # order, so the session id and protocol version it hands back are on every
  # request after it. From then on each request is posted from its own task,
  # so one slow request never holds up the others.
  defp concurrent?(_message, %{protocol_version: nil}), do: false

  defp concurrent?(message, _state) do
    case JSON.decode(message) do
      {:ok, %{"id" => _id, "method" => _method}} -> true
      _other -> false
    end
  end

  defp answer({:ok, response}, state) do
    Logging.transport_event("got_http_response", %{status: response.status})
    handle_response(response, state)
  end

  defp answer({:error, {:http_error, 404, _body}}, %{session_id: session_id} = state) when not is_nil(session_id) do
    Logging.transport_event("session_expired", %{session_id: session_id})
    GenServer.cast(state.client, :session_expired)
    {{:error, :session_expired}, %{state | session_id: nil}}
  end

  defp answer({:error, reason}, state) do
    Logging.transport_event("http_request_error", %{reason: inspect(reason)}, level: :error)
    log_error(reason)
    {{:error, reason}, state}
  end

  defp handle_response(%{headers: headers, body: body, status: status}, state) do
    new_state =
      state
      |> update_session_id(headers)
      |> maybe_start_sse_on_session_acquired(state)

    Logging.transport_event("http_response", %{
      status: status,
      content_type: get_content_type(headers),
      body_size: byte_size(body),
      has_session: not is_nil(new_state.session_id)
    })

    case {status, get_content_type(headers)} do
      {202, _} ->
        {:ok, new_state}

      {_, "application/json"} ->
        {:ok, forward_to_client(body, new_state)}

      {_, "text/event-stream"} ->
        forward_sse_response(body, new_state)

      {_, content_type} ->
        {{:error, {:unsupported_content_type, content_type}}, new_state}
    end
  end

  defp forward_to_client(message, %{client: client} = state) do
    emit_telemetry(:receive, state, %{message_size: byte_size(message)})
    GenServer.cast(client, {:response, message})
    maybe_store_protocol_version(state, message)
  end

  # Per MCP 2025-06-18, once the server has answered initialize the client
  # MUST send the negotiated protocol version on the MCP-Protocol-Version
  # header of every subsequent request. The transport learns it from the
  # initialize response as it flows through to the client.
  defp maybe_store_protocol_version(%{protocol_version: nil} = state, message) do
    case JSON.decode(message) do
      {:ok, %{"result" => %{"protocolVersion" => version}}} when is_binary(version) ->
        %{state | protocol_version: version}

      _ ->
        state
    end
  end

  defp maybe_store_protocol_version(state, _message), do: state

  # The body was read whole, so its events are forwarded here, in order,
  # before the send is answered.
  defp forward_sse_response(body, state) do
    {:ok, body |> SSE.Parser.run() |> Enum.reduce(state, &handle_sse_event/2)}
  rescue
    e ->
      Logging.transport_event("sse_parse_error", %{error: e}, level: :warning)
      {{:error, :sse_parse_error}, state}
  end

  defp handle_sse_event({:error, :halted}, state) do
    Logging.transport_event("sse_halted", "SSE stream ended")
    state
  end

  defp handle_sse_event(%Event{data: data, id: id}, state) do
    new_state = if id, do: %{state | last_event_id: id}, else: state
    forward_to_client(data, new_state)
  end

  defp handle_sse_event(event, state) do
    Logging.transport_event("unknown_sse_event", event, level: :warning)
    state
  end

  defp put_session_header(headers, nil), do: headers

  defp put_session_header(headers, session_id), do: Map.put(headers, "mcp-session-id", session_id)

  defp put_protocol_version_header(headers, nil), do: headers

  defp put_protocol_version_header(headers, version), do: Map.put(headers, "mcp-protocol-version", version)

  defp update_session_id(state, headers) do
    case get_header(headers, "mcp-session-id") do
      nil -> state
      session_id -> %{state | session_id: session_id}
    end
  end

  defp get_header(headers, name) do
    headers
    |> Enum.find(fn {key, _} -> String.downcase(key) == String.downcase(name) end)
    |> case do
      {_, value} -> value
      nil -> nil
    end
  end

  defp get_content_type(headers) do
    headers
    |> get_header("content-type")
    |> case do
      nil -> "application/json"
      value -> value |> String.split(";") |> List.first() |> String.trim()
    end
  end

  defp emit_telemetry(event, state, extra_metadata \\ %{}) do
    metadata = %{
      transport: :streamable_http,
      mcp_url: URI.to_string(state.mcp_url),
      client: state.client
    }

    event_name =
      case event do
        :init -> Telemetry.event_transport_init()
        :connect -> Telemetry.event_transport_connect()
        :send -> Telemetry.event_transport_send()
        :receive -> Telemetry.event_transport_receive()
        :terminate -> Telemetry.event_transport_terminate()
      end

    Telemetry.execute(
      event_name,
      %{system_time: System.system_time()},
      Map.merge(metadata, extra_metadata)
    )
  end

  defp log_error({:http_error, status, body}) do
    Logging.transport_event("http_error", %{status: status, body: body}, level: :error)
  end

  defp log_error(reason) do
    Logging.transport_event("request_error", %{reason: reason}, level: :error)
  end

  # Additional helper functions for SSE support

  defp maybe_start_sse_connection(%{enable_sse: false} = state), do: state

  defp maybe_start_sse_connection(%{enable_sse: true, session_id: nil} = state), do: state

  defp maybe_start_sse_connection(%{enable_sse: true, sse_task: task} = state) when not is_nil(task), do: state

  defp maybe_start_sse_connection(%{enable_sse: true} = state) do
    pid = start_sse_task(state)
    %{state | sse_task: pid}
  end

  defp maybe_start_sse_on_session_acquired(%{session_id: nil} = new_state, _old_state), do: new_state

  defp maybe_start_sse_on_session_acquired(new_state, %{session_id: nil}) do
    maybe_start_sse_connection(new_state)
  end

  defp maybe_start_sse_on_session_acquired(new_state, _old_state), do: new_state

  defp start_task_supervisor do
    {:ok, tasks} = Task.Supervisor.start_link()
    tasks
  end

  defp start_sse_task(state) do
    parent = self()
    {:ok, pid} = Task.start(fn -> run_sse_task(parent, state) end)
    Process.monitor(pid)
    pid
  end

  defp run_sse_task(parent, state) do
    opts =
      state.http_options
      |> Keyword.put(:dest, self())
      |> Keyword.put(:finch_name, state.finch_name)

    state.mcp_url
    |> URI.to_string()
    |> SSE.connect(build_sse_headers(state), opts)
    |> Enum.each(&send(parent, {:sse_event, &1}))

    send(parent, {:sse_closed, :normal})
  end

  defp build_sse_headers(state) do
    state.headers
    |> Map.put("accept", "text/event-stream")
    |> put_session_header(state.session_id)
    |> put_protocol_version_header(state.protocol_version)
    |> put_last_event_id_header(state.last_event_id)
  end

  defp delete_session(state) do
    headers =
      state.headers
      |> put_session_header(state.session_id)
      |> put_protocol_version_header(state.protocol_version)

    options = state.http_options

    request =
      HTTP.build(:delete, URI.to_string(state.mcp_url), headers, nil)

    case HTTP.follow_redirect(request, state.finch_name, options) do
      {:ok, %{status: status}} when status in [200, 405] ->
        :ok

      error ->
        Logging.transport_event("session_delete_failed", %{error: error}, level: :debug)

        :ok
    end
  end

  defp put_last_event_id_header(headers, nil), do: headers

  defp put_last_event_id_header(headers, event_id), do: Map.put(headers, "last-event-id", event_id)
end
