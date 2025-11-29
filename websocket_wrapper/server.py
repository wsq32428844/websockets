import asyncio
from websockets.asyncio.server import serve, ServerConnection
from websockets.asyncio.connection import broadcast
from typing import List, Tuple, Dict, Callable, Optional


class WebSocketServer:
    def __init__(self, host: str = 'localhost', port: int = 8765):
        self.host = host
        self.port = port
        self.server = None
        self.connections: Dict[Tuple[str, int], ServerConnection] = {}
        self.data_received_callback: Callable[[str, Tuple[str, int]], None] = None
        self.client_connected_callback: Callable[[Tuple[str, int]], None] = None
        self.client_disconnected_callback: Callable[[Tuple[str, int]], None] = None
        self.heartbeat_interval: int = 15  # Send heartbeat every 15 seconds
        self.heartbeat_timeout: int = 30  # Close connection if no heartbeat for 30 seconds
        self.client_last_seen: Dict[Tuple[str, int], float] = {}
        self.heartbeat_task: Optional[asyncio.Task[None]] = None

    def on_data_received(self, callback: Callable[[str, Tuple[str, int]], None]) -> None:
        """
        Register a callback function to handle received data.
        The callback will be called with two parameters:
        - content: string containing the received data
        - client_addr: tuple (ip, port) of the client that sent the data
        """
        self.data_received_callback = callback

    def on_client_connected(self, callback: Callable[[Tuple[str, int]], None]) -> None:
        """
        Register a callback function to handle new client connections.
        The callback will be called with a tuple (ip, port) of the connected client.
        """
        self.client_connected_callback = callback

    def on_client_disconnected(self, callback: Callable[[Tuple[str, int]], None]) -> None:
        """
        Register a callback function to handle client disconnections.
        The callback will be called with a tuple (ip, port) of the disconnected client.
        """
        self.client_disconnected_callback = callback

    async def handle_connection(self, websocket: ServerConnection) -> None:
        """Handle new client connection and manage it"""
        # Get client address
        client_addr = websocket.remote_address
        if not isinstance(client_addr, tuple) or len(client_addr) != 2:
            # Invalid address, close connection
            await websocket.close()
            return

        client_ip, client_port = client_addr
        client_key = (client_ip, client_port)

        try:
            # Add client to connections
            self.connections[client_key] = websocket
            self.client_last_seen[client_key] = asyncio.get_event_loop().time()
            
            # Trigger client connected callback
            if self.client_connected_callback:
                self.client_connected_callback(client_key)

            # Handle incoming messages without closing the connection
            while True:
                try:
                    message = await websocket.recv()
                    self.client_last_seen[client_key] = asyncio.get_event_loop().time()
                    if isinstance(message, bytes) and message == b'ping':
                        # Handle ping message
                        await websocket.pong()
                        print(f"Received ping from {client_ip}:{client_port}, sent pong")
                    else:
                        if self.data_received_callback:
                            self.data_received_callback(message, client_key)
                except websockets.exceptions.ConnectionClosedOK:
                    print(f"Client {client_ip}:{client_port} closed connection normally")
                    # Remove client from connections
                    if client_key in self.connections:
                        del self.connections[client_key]
                    if client_key in self.client_last_seen:
                        del self.client_last_seen[client_key]
                    # Trigger client disconnected callback
                    if self.client_disconnected_callback:
                        self.client_disconnected_callback(client_key)
                    # Break the loop to close the connection
                    break
                except websockets.exceptions.ConnectionClosedError:
                    print(f"Client {client_ip}:{client_port} closed connection with error")
                    # Remove client from connections
                    if client_key in self.connections:
                        del self.connections[client_key]
                    if client_key in self.client_last_seen:
                        del self.client_last_seen[client_key]
                    # Trigger client disconnected callback
                    if self.client_disconnected_callback:
                        self.client_disconnected_callback(client_key)
                    # Break the loop to close the connection
                    break
                except Exception as e:
                    # Handle connection errors
                    print(f"Connection error with {client_ip}:{client_port}: {e}")
                    # Don't break the loop, keep the connection open
                    continue

        except websockets.exceptions.ConnectionClosedOK:
            print(f"Client {client_ip}:{client_port} closed connection normally")
        except websockets.exceptions.ConnectionClosedError:
            print(f"Client {client_ip}:{client_port} closed connection with error")
        except Exception as e:
            # Handle connection errors
            print(f"Connection error with {client_ip}:{client_port}: {e}")

        finally:
            # Remove client from connections
            if client_key in self.connections:
                del self.connections[client_key]
            if client_key in self.client_last_seen:
                del self.client_last_seen[client_key]
            # Trigger client disconnected callback
            if self.client_disconnected_callback:
                self.client_disconnected_callback(client_key)

    def broadcast(self, content: str) -> None:
        """
        Broadcast a message to all connected clients.
        content: The message to broadcast (string)
        """
        broadcast(self.connections.values(), content)

    def get_clients(self) -> List[Tuple[str, int]]:
        """
        Get a list of all connected clients' IP addresses and ports.
        Returns: List of tuples (ip, port)
        """
        return list(self.connections.keys())

    async def send(self, ip: str, port: int, content: str) -> int:
        """
        Send a message to a specific client.
        ip: Client IP address
        port: Client port
        content: The message to send (string)
        Returns:
            -1: Client is not connected
             0: Message sent successfully
             1: Message failed to send
        """
        client_key = (ip, port)
        if client_key not in self.connections:
            return -1

        try:
            # Since send is async, we need to run it in the loop
            client_connection = self.connections[client_key]
            await client_connection.send(content)
            return 0
        except Exception as e:
            print(f"Failed to send message to {ip}:{port}: {e}")
            return 1

    async def start(self) -> None:
        """Start the WebSocket server"""
        self.server = await serve(
            self.handle_connection,
            self.host,
            self.port
        )
        print(f"WebSocket server started on ws://{self.host}:{self.port}")
        # Start heartbeat task
        self.heartbeat_task = asyncio.create_task(self._run_heartbeat())

    async def _run_heartbeat(self) -> None:
        """Run heartbeat task to keep connections alive"""
        while True:
            await asyncio.sleep(self.heartbeat_interval)
            current_time = asyncio.get_event_loop().time()
            # Check for inactive clients
            for client_key, last_seen in list(self.client_last_seen.items()):
                if current_time - last_seen > self.heartbeat_timeout:
                    print(f"Client {client_key} timed out, closing connection")
                    if client_key in self.connections:
                        await self.connections[client_key].close()
            # Send heartbeat to all connected clients
            for client_key, connection in self.connections.items():
                try:
                    await connection.ping()
                except websockets.exceptions.ConnectionClosed:
                    # Connection already closed, will be handled in handle_connection
                    pass

    async def _reconnect_client(self, client_ip: str, client_port: int) -> Optional[ServerConnection]:
        """Attempt to reconnect a client that has disconnected"""
        try:
            # Create a new connection to the client
            uri = f"ws://{client_ip}:{client_port}"
            websocket = await websockets.connect(uri)
            return websocket
        except Exception as e:
            print(f"Failed to reconnect client {client_ip}:{client_port}: {e}")
            return None

    async def stop(self) -> None:
        """Stop the WebSocket server"""
        if self.heartbeat_task:
            self.heartbeat_task.cancel()
            try:
                await self.heartbeat_task
            except asyncio.CancelledError:
                print("Heartbeat task stopped")
        if self.server:
            self.server.close()
            await self.server.wait_closed()
            print("WebSocket server stopped")

    async def run_forever(self) -> None:
        """Run the WebSocket server indefinitely"""
        if not self.server:
            await self.start()
        await self.server.serve_forever()
