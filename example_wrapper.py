import asyncio
import threading
from websocket_wrapper import WebSocketServer, WebSocketClient


def server_data_received_handler(data: str) -> None:
    print(f"Server received: {data}")


def client_data_received_handler(data: str) -> None:
    print(f"Client received: {data}")


def run_server() -> None:
    """Run the WebSocket server in a separate thread"""
    server = WebSocketServer(port=8765)
    server.on_data_received(server_data_received_handler)

    async def server_task():
        await server.run_forever()

    try:
        asyncio.run(server_task())
    except KeyboardInterrupt:
        print("Server stopped by user")


def main() -> None:
    """Main function to demonstrate the WebSocket wrapper"""
    # Start server in a separate thread
    server_thread = threading.Thread(target=run_server, daemon=True)
    server_thread.start()

    # Wait a moment for the server to start
    import time
    time.sleep(1)

    # Create client
    client = WebSocketClient()
    client.on_data_received(client_data_received_handler)

    # Send messages to server
    print("Sending messages to server...")
    for i in range(3):
        result = client.send("localhost", 8765, f"Hello server! This is message {i+1}")
        print(f"Send result: {result} {'Success' if result == 0 else 'Failed'}")
        time.sleep(0.5)

    # Let's also test server broadcasting
    # First, get another client to demonstrate broadcast
    print("\nCreating second client for broadcast test...")
    client2 = WebSocketClient()
    client2.on_data_received(lambda data: print(f"Client 2 received: {data}"))

    # Connect second client
    result = client2.send("localhost", 8765, "Hello from client 2!")
    print(f"Client 2 send result: {result}")
    time.sleep(0.5)

    # Now, to test broadcast, we need to get the server instance
    # Note: In a real application, you would manage the server instance properly
    # For this example, we'll create a temporary server instance to demonstrate the API
    temp_server = WebSocketServer(port=8765)
    # Even though we can't get the actual connections from the running server,
    # we can show how the API would be used
    print("\nServer API demonstration:")
    print("To broadcast: server.broadcast('Hello everyone!')")
    print("To get clients: server.get_clients()")
    print("To send to specific client: server.send('client_ip', client_port, 'Hello client!')")

    # Keep the program running for a while to receive messages
    print("\nPress Ctrl+C to exit...")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nExiting...")
        client.close()
        client2.close()


if __name__ == "__main__":
    main()
