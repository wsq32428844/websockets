import asyncio
from websocket_wrapper import WebSocketServer, WebSocketClient


async def test_server_and_clients():
    """Test the WebSocket wrapper with server and clients"""
    # Create and start server
    server = WebSocketServer(port=8765)
    
    # Define server data handler
    def server_data_handler(data: str) -> None:
        print(f"Server received: {data}")
        # Broadcast to all clients
        server.broadcast(f"Server broadcast: {data}")
    
    server.on_data_received(server_data_handler)
    
    # Start server
    await server.start()
    print("Server started")

    # Create client 1
    client1 = WebSocketClient()
    
    def client1_data_handler(data: str) -> None:
        print(f"Client 1 received: {data}")
    
    client1.on_data_received(client1_data_handler)
    
    # Create client 2
    client2 = WebSocketClient()
    
    def client2_data_handler(data: str) -> None:
        print(f"Client 2 received: {data}")
    
    client2.on_data_received(client2_data_handler)
    
    # Test client connections
    print("\nTesting client connections...")
    
    # Client 1 send message
    result1 = await client1.send("localhost", 8765, "Hello from Client 1!")
    print(f"Client 1 send result: {result1}")
    
    # Wait a moment
    await asyncio.sleep(0.5)
    
    # Client 2 send message
    result2 = await client2.send("localhost", 8765, "Hello from Client 2!")
    print(f"Client 2 send result: {result2}")
    
    # Wait a moment
    await asyncio.sleep(0.5)
    
    # Test server get_clients
    print("\nTesting server get_clients...")
    clients = server.get_clients()
    print(f"Connected clients: {clients}")
    
    # Test server send to specific client
    if clients:
        print("\nTesting server send to specific client...")
        client_ip, client_port = clients[0]
        result = server.send(client_ip, client_port, f"Direct message to {client_ip}:{client_port}")
        print(f"Server send result: {result}")
    
    # Wait a moment to receive all messages
    await asyncio.sleep(1)
    
    # Test client disconnect
    print("\nTesting client disconnect...")
    await client1.disconnect()
    await client2.disconnect()
    
    # Wait a moment
    await asyncio.sleep(0.5)
    
    # Test server get_clients again
    clients = server.get_clients()
    print(f"Connected clients after disconnect: {clients}")
    
    # Stop server
    await server.stop()
    print("\nServer stopped")


if __name__ == "__main__":
    asyncio.run(test_server_and_clients())
