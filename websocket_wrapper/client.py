import asyncio
import websockets
from websockets.asyncio.client import connect, ClientConnection
from websockets.protocol import State
from typing import Callable, Optional


class WebSocketClient:
    def __init__(self):
        self.connection: Optional[ClientConnection] = None
        self.data_received_callback: Callable[[str], None] = None
        self.message_handler_task: Optional[asyncio.Task[None]] = None
        # No need to create or get event loop since asyncio.run() handles this
        self.loop: Optional[asyncio.AbstractEventLoop] = None
        self.executor = None
        self.current_ip: Optional[str] = None
        self.current_port: Optional[int] = None
        self.current_protocol: Optional[str] = None

    def on_data_received(self, callback: Callable[[str], None]) -> None:
        """
        Register a callback function to handle received data.
        The callback will be called with a string parameter containing the received data.
        """
        self.data_received_callback = callback

    async def _handle_messages(self) -> None:
        """Handle incoming messages from the server"""
        print("Starting message handler")
        if not self.connection:
            print("No connection available, exiting message handler")
            return

        try:
            # Wait for connection to be in OPEN state
            print(f"Message handler starting, connection state: {self.connection.state}")
            # If connection is already closing, don't wait
            if self.connection.state == 3:  # 3 is State.CLOSING
                print("Connection is already closing, exiting message handler")
                return
            max_wait_time = 5.0  # Maximum wait time in seconds
            wait_start = asyncio.get_event_loop().time()
            while self.connection and self.connection.state != 2:  # 2 is State.OPEN
                if asyncio.get_event_loop().time() - wait_start > max_wait_time:
                    print("Connection timed out while waiting to be ready for message handling")
                    return
                print(f"Waiting for connection to be ready for message handling, current state: {self.connection.state}")
                await asyncio.sleep(0.1)

            if not self.connection or self.connection.state != 2:  # Only State.OPEN (2) is acceptable for message handling
                print("Connection is not ready for message handling")
                return

            print("Connection is ready for message handling")

            # Receive messages without closing the connection
            print("Starting message reception loop")
            while self.connection and self.connection.state == 2:
                try:
                    message = await asyncio.wait_for(self.connection.recv(), timeout=30.0)
                    if isinstance(message, bytes) and message == b'ping':
                        # Handle ping message
                        await self.connection.pong()
                        print("Received ping, sent pong")
                    else:
                        print(f"Received message: {message}")
                        if self.data_received_callback:
                            self.data_received_callback(message)
                except asyncio.TimeoutError:
                    # Timeout to check connection state
                    await asyncio.sleep(0.1)
                except websockets.exceptions.ConnectionClosed:
                    print("Connection closed by server")
                    # Reconnect to the server
                    if self.current_ip and self.current_port:
                        print(f"Reconnecting to {self.current_ip}:{self.current_port}...")
                        await self._connect_async(self.current_ip, self.current_port, self.current_protocol)
                    else:
                        print("No server information available for reconnection")
                        break
                except Exception as e:
                    print(f"Message reception error: {e}")
                    break
            print("Message reception loop exited")
            # Connection is still open, keep it for future use
            if self.connection and self.connection.state == 2:
                print("Connection is still open, keeping it for future use")
        except websockets.exceptions.ConnectionClosed as e:
            print(f"Connection closed: {e}")
        except Exception as e:
            # Don't print error when connection is closed intentionally
            if self.connection and self.connection.state != 1:  # 1 is State.CLOSED
                print(f"Message handling error: {e}")
        finally:
            print(f"Message handler exiting, connection state: {self.connection.state if self.connection else 'None'}")
            # Don't close connection here - let _send_async handle reconnection
            if self.connection:
                if self.connection.state == 2:  # 2 is State.OPEN
                    # Keep the connection open for future use
                    print("Keeping connection open for future use")
                elif self.connection.state == 3:  # 3 is State.CLOSING
                    # Don't wait for connection to close if we're still in _send_async
                    print("Connection is closing, will be handled by _send_async")
                    # Keep connection object for future use
                    print("Keeping connection object for future use")
                else:
                    # Clean up closed connection
                    print("Cleaning up closed connection...")
                    self.connection = None
            # Connection will be closed when disconnect() is called explicitly

    async def _connect_async(self, ip: str, port: int, protocol: str = "ws") -> int:
        """Asynchronous implementation of connect"""
        if self.connection and self.connection.state == 2:  # Already connected
            print("Already connected to server")
            return 0
        # If connection is closing, close it and create a new one
        if self.connection and self.connection.state == 3:  # 3 is State.CLOSING
            print("Connection is closing, closing it and creating new connection...")
            try:
                await self.connection.close()
            except Exception:
                pass  # Ignore exceptions when closing
            self.connection = None
        print(f"Establishing new connection to {protocol}://{ip}:{port}")
        ws_uri = f"{protocol}://{ip}:{port}"
        # Set current connection information for reconnection
        self.current_ip = ip
        self.current_port = port
        self.current_protocol = protocol
        # Try to connect, if it's closed immediately, try again
        max_retry = 3
        retry_count = 0
        while retry_count < max_retry:
            self.connection = await connect(ws_uri)
            print(f"Connection established, state: {self.connection.state}")
            # Check if connection is in OPEN state (2 is State.OPEN)
            if self.connection.state == 2:
                print("Connection is successfully opened")
                break
            print(f"Connection was closed immediately (state: {self.connection.state}), retrying...")
            retry_count += 1
            await asyncio.sleep(0.1)
        if retry_count >= max_retry:
            print(f"Failed to establish connection after {max_retry} retries")
            self.connection = None
            return -1
        # Wait for connection to be in OPEN state
        max_wait_time = 5.0  # Maximum wait time in seconds
        wait_start = asyncio.get_event_loop().time()
        while self.connection and self.connection.state != 2:  # 2 is State.OPEN
            if asyncio.get_event_loop().time() - wait_start > max_wait_time:
                print("Connection timed out while waiting to be ready")
                self.connection = None
                return -1
            print(f"Waiting for connection to be ready, current state: {self.connection.state}")
            await asyncio.sleep(0.1)  # Give some time for connection to transition to OPEN
        if not self.connection:
            print("Connection closed while waiting to be ready")
            return -1
        print(f"Connection is now ready, state: {self.connection.state}")
        # Start message handler task
        print("Starting message handler task")
        self.message_handler_task = asyncio.create_task(self._handle_messages())
        print(f"Message handler task created: {self.message_handler_task}")
        print(f"Connection state after starting handler: {self.connection.state}")
        return 0

    async def _send_async(self, ip: str, port: int, content: str, protocol: str = "ws") -> int:
        """Asynchronous implementation of send"""
        try:
            print(f"_send_async called with ip={ip}, port={port}, content={content}, protocol={protocol}")
            print(f"Current connection state: {self.connection.state if self.connection else 'None'}")
            # If not connected, establish connection
            if not self.connection or self.connection.state != 2:
                connect_result = await self._connect_async(ip, port, protocol)
                if connect_result != 0:
                    return connect_result
            # Send message
            print(f"Sending message: {content}")
            try:
                await self.connection.send(content)
                print(f"Message sent successfully")
                print(f"Connection state after send: {self.connection.state}")
                # Keep connection open for future use
                print("Keeping connection open for future use")
                return 0
            except websockets.exceptions.ConnectionClosed as e:
                print(f"Connection closed while sending message: {e}")
                # Keep connection object for future use
                print("Keeping connection object for future use")
                # Reconnect to the server
                if self.current_ip and self.current_port:
                    print(f"Reconnecting to {self.current_ip}:{self.current_port}...")
                    await self._connect_async(self.current_ip, self.current_port, self.current_protocol)
                else:
                    print("No server information available for reconnection")
                return 1  # Indicate connection was closed
        except Exception as e:
            print(f"Error in _send_async: {e}")
            return -1  # Indicate error

    async def send_sync(self, ip: str, port: int, content: str, protocol: str = "ws") -> int:
        """
        Synchronous version of send() method.
        This method will automatically connect to the server if not already connected.
        ip: Server IP address
        port: Server port
        content: The message to send (string)
        protocol: Protocol to use ("ws" or "wss")
        Returns:
            -1: Failed to connect to the server
             0: Message sent successfully
             1: Message failed to send
        """
        return await self._send_async(ip, port, content, protocol)

    async def connect(self, ip: str, port: int) -> int:
        """
        Asynchronously connect to the WebSocket server
        ip: Server IP address
        port: Server port
        Returns:
            0: Connection successful
            -1: Connection failed
        """
        return await self._connect_async(ip, port)
    
    async def send_sync(self, ip: str, port: int, content: str, protocol: str = "ws") -> int:
        """
        Synchronous version of send() method.
        This method will automatically connect to the server if not already connected.
        ip: Server IP address
        port: Server port
        content: The message to send (string)
        protocol: Protocol to use ("ws" or "wss")
        Returns:
            -1: Failed to connect to the server
             0: Message sent successfully
             1: Message failed to send
        """
        try:
            # Directly await the async function since this will be called from an async context
            result = await self._send_async(ip, port, content, protocol)
            # Keep the connection open by keeping the message handler task alive
            if self.message_handler_task:
                await asyncio.sleep(0.1)  # Give some time for the message handler to continue running
            return result
        except Exception as e:
            print(f"Error in send_sync: {e}")
            return 1

    async def connect_sync(self, ip: str, port: int) -> int:
        """
        Synchronously connect to the WebSocket server
        ip: Server IP address
        port: Server port
        Returns:
            0: Connection successful
            -1: Connection failed
        """
        try:
            # Directly await the async function since this will be called from an async context
            return await self._connect_async(ip, port)
        except Exception as e:
            print(f"Error in connect_sync: {e}")
            return -1

    async def disconnect(self) -> None:
        """
        Asynchronously disconnect from the server
        """
        # Cancel the message handler task if it exists
        if self.message_handler_task:
            self.message_handler_task.cancel()
            try:
                await self.message_handler_task
            except asyncio.CancelledError:
                pass
        
        # Close the connection
        if self.connection and self.connection.state == 2:  # 2 is State.OPEN
            await self.connection.close()
        self.connection = None
        # Clean up message handler task
        self.message_handler_task = None

    async def close(self) -> None:
        """Synchronously disconnect from the server"""
        try:
            # Directly await the async function since this will be called from an async context
            await self.disconnect()
        except Exception as e:
            print(f"Error in close: {e}")
