import asyncio
from websockets.asyncio.client import connect
from websockets.asyncio.server import serve


async def test_basic_connection():
    """Test basic WebSocket connection"""
    # Define a simple echo handler
    async def echo(websocket):
        async for message in websocket:
            print(f"Server received: {message}")
            await websocket.send(message)
    
    # Start server
    server = await serve(echo, "localhost", 8765)
    print("Server started on ws://localhost:8765")
    
    # Test client connection
    async with connect("ws://localhost:8765") as websocket:
        print("Client connected")
        
        # Send a message
        await websocket.send("Hello from client!")
        print("Message sent")
        
        # Wait for response
        response = await websocket.recv()
        print(f"Client received: {response}")
        
        # Keep connection open for a while
        await asyncio.sleep(1)
        print("Client connection closed")
    
    # Stop server
    server.close()
    await server.wait_closed()
    print("Server stopped")


if __name__ == "__main__":
    asyncio.run(test_basic_connection())
