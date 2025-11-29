import asyncio
from websocket_wrapper import WebSocketServer, WebSocketClient


async def test_wrapper():
    """Test the WebSocket wrapper with detailed debugging"""
    # Create and start server
    server = WebSocketServer(port=8765)
    connected_clients = []
    
    async def server_data_handler(data: str, client_addr: tuple) -> None:
        print(f"Server received from {client_addr}: {data}")
        # Echo the message back
        await server.send(client_addr[0], client_addr[1], f"Echo: {data}")
    
    def client_connected_handler(client_addr: tuple) -> None:
        print(f"Client connected: {client_addr}")
        connected_clients.append(client_addr)
    
    def client_disconnected_handler(client_addr: tuple) -> None:
        print(f"Client disconnected: {client_addr}")
        if client_addr in connected_clients:
            connected_clients.remove(client_addr)
    
    server.on_data_received(server_data_handler)
    server.on_client_connected(client_connected_handler)
    server.on_client_disconnected(client_disconnected_handler)
    
    # Start server
    await server.start()
    print("Server started on ws://localhost:8765")
    
    # Add a delay to ensure server is fully ready
    await asyncio.sleep(0.1)
    
    # Create client
    client = WebSocketClient()
    
    def client_data_handler(data: str) -> None:
        print(f"Client received: {data}")
    
    client.on_data_received(client_data_handler)
    
    # Test client connection
    print("\nTesting client connection...")
    result = await client.send_sync("localhost", 8765, "Hello from client!")
    print(f"Send result: {result}")
    
    # Wait for response
    await asyncio.sleep(0.1)
    
    # Test second message
    print("\nTesting second message...")
    result = await client.send_sync("localhost", 8765, "Second message")
    print(f"Send result: {result}")
    
    # Wait for response
    await asyncio.sleep(0.1)
    
    # Check connection status
    print(f"\nClient connection status: {client.connection.state if client.connection else 'Not connected'}")
    
    # Keep connection open for a while to test
    await asyncio.sleep(5.0)
    
    # Check connection status again
    print(f"\nClient connection status after 5 seconds: {client.connection.state if client.connection else 'Not connected'}")
    
    # Keep the connection open indefinitely
    print("\nKeeping connection open indefinitely...")
    while True:
        await asyncio.sleep(3600)  # Sleep for 1 hour


if __name__ == "__main__":
    asyncio.run(test_wrapper())
