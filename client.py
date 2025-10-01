import json
import threading
from websocket import WebSocketApp

# Event to synchronize user input with server acknowledgment
ack_event = threading.Event()


def on_message(ws, message):
    try:
        data = json.loads(message)
        if "content" in data:
            print(data["content"], end="", flush=True)  # <-- flush!
        elif "ack" in data and data["ack"] is True:
            print("\n", flush=True)
            ack_event.set()
        else:
            print(f"Message received: {data}", flush=True)
    except json.JSONDecodeError as e:
        print(f"Error parsing message: {e}", flush=True)


def on_error(ws, error):
    """Handles errors."""
    print(f"WebSocket error: {error}")


def on_close(ws, close_status_code, close_msg):
    """Handles WebSocket closure."""
    print(f"WebSocket closed: {close_status_code} - {close_msg}")


def on_open(ws):
    """Called when the WebSocket connection is established."""
    print("WebSocket connection opened.")
    # Start a thread to handle user input
    threading.Thread(target=user_input_handler, args=(ws,), daemon=True).start()


def user_input_handler(ws):
    """Continuously takes user input and sends it to the WebSocket."""
    while True:
        ack_event.wait()  # Wait for acknowledgment before asking for new input
        ack_event.clear()  # Reset the event
        user_input = input("Enter a message to send: ")
        if user_input.lower() == "exit":
            ws.close()
            break
        else:
            try:
                ws.send(json.dumps({"q": user_input}))
            except Exception as e:
                print(f"Error sending message: {e}")


# WebSocket server URL
websocket_url = "ws://127.0.0.1:8000/ws_query"

# Create the WebSocketApp instance
ws = WebSocketApp(
    websocket_url, on_message=on_message, on_error=on_error, on_close=on_close
)

# Set the on_open callback
ws.on_open = on_open

# Initialize the acknowledgment event
ack_event.set()  # Allow the first input without waiting

# Run the WebSocket app
ws.run_forever()
