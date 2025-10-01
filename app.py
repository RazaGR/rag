from litestar import Litestar, WebSocket, get
from litestar.handlers import WebsocketListener
from litestar.channels import ChannelsPlugin
from litestar.channels.backends.memory import MemoryChannelsBackend
import asyncio
import json
from db import query_documents, create_collection


# -------------------------------
# HTTP routes
# -------------------------------
@get("/")
async def index() -> str:
    return "Hello, world!"


@get("/cc")
async def collection_create() -> str:
    create_collection()
    return "done"


# -------------------------------
# WebSocket handler
# -------------------------------
memory_backend = MemoryChannelsBackend()
channels_plugin = ChannelsPlugin(
    backend=memory_backend, arbitrary_channels_allowed=True
)


class QueryHandler(WebsocketListener):
    path = "/ws_query"

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.connections = {}  # Dictionary to track connections

    async def on_accept(self, socket: WebSocket) -> None:
        # Add the WebSocket to the connections dictionary
        self.connections[socket] = asyncio.get_running_loop()
        print("[on_accept] WebSocket connected.")

    async def on_disconnect(self, socket: WebSocket) -> None:
        # Remove the WebSocket from the connections dictionary
        if socket in self.connections:
            del self.connections[socket]
        print("[on_disconnect] WebSocket disconnected.")

    async def on_receive(self, socket: WebSocket, data: str) -> str:
        try:
            obj = json.loads(data)
            user_query = obj.get("q", "")
        except json.JSONDecodeError:
            # throw error if JSON is invalid
            return json.dumps({"error": "Invalid JSON"})

        print(f"[on_receive] Received query: {user_query}")

        # Get the event loop associated with this socket
        event_loop = self.connections.get(socket)

        if not event_loop:
            return json.dumps({"error": "Connection not found"})

        def streaming_callback(chunk):
            async def do_publish():
                try:
                    # print(chunk.content, end="", flush=True)
                    await socket.send_text(
                        json.dumps({"content": chunk.content, "meta": chunk.meta})
                    )
                except Exception as e:
                    print(f"Error sending message: {e}")

            # Schedule it on the connection's event loop
            asyncio.run_coroutine_threadsafe(do_publish(), event_loop)

        # Run Haystack pipeline in a background thread
        await asyncio.to_thread(lambda: query_documents(user_query, streaming_callback))

        # Return an ACK to the sender, but DO NOT close the socket
        return json.dumps({"ack": True})


app = Litestar([QueryHandler], plugins=[channels_plugin])

app = Litestar(
    route_handlers=[index, collection_create, QueryHandler],
    plugins=[channels_plugin],
)

