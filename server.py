import sys
import json
import functools
from PyQt5.QtWidgets import (
    QApplication, QMainWindow, QWidget, QVBoxLayout, QHBoxLayout,
    QLabel, QLineEdit, QPushButton, QTextEdit, QGroupBox, QSplitter
)
from PyQt5.QtCore import Qt, QThread, pyqtSignal
import websockets
import asyncio


class WebSocketServer(QThread):
    """WebSocket server thread"""
    client_connected = pyqtSignal(str)
    client_disconnected = pyqtSignal(str)
    message_received = pyqtSignal(str)
    server_started = pyqtSignal(int)
    server_error = pyqtSignal(str)
    
    def __init__(self, port=8765):
        super().__init__()
        self.port = port
        self.server = None
        self.loop = asyncio.new_event_loop()
        
    def run(self):
        """Run the WebSocket server in a separate thread"""
        asyncio.set_event_loop(self.loop)
        try:
            self.loop.create_task(self.start_server())
            self.loop.run_forever()
        except Exception as e:
            print(f"Server error: {e}")
        
    async def start_server(self):
        """Start the WebSocket server"""
        try:
            # 正确传递handler函数（直接传递方法引用）
            self.server = await websockets.serve(
                self.handle_client, "0.0.0.0", self.port
            )
            self.server_started.emit(self.port)
        except Exception as e:
            self.server_error.emit(f"Server start failed: {str(e)}")
            
    async def handle_client(self, websocket):
        """Handle client connections"""
        try:
            client_address = websocket.remote_address
            client_id = f"{client_address[0]}:{client_address[1]}"
            
            self.client_connected.emit(client_id)
            
            # 保持连接打开
            while True:
                message = await websocket.recv()
                self.message_received.emit(message)
                
                # 向客户端发送响应
                response = {
                    "status": "success",
                    "message": "Message received",
                    "data": message
                }
                await websocket.send(json.dumps(response))
        except websockets.exceptions.ConnectionClosed:
            pass
        except Exception as e:
            print(f"Client error: {e}")
        finally:
            self.client_disconnected.emit(client_id)
            
    def stop(self):
        """Stop the WebSocket server"""
        if self.server:
            # Close the server
            self.loop.call_soon_threadsafe(self.server.close)
            # Create a future to wait for server to close
            close_future = asyncio.run_coroutine_threadsafe(self.server.wait_closed(), self.loop)
            # Wait for the close to complete
            close_future.result()
        # Stop the event loop
        self.loop.call_soon_threadsafe(self.loop.stop)
        # Wait for the thread to finish
        self.wait()


class ServerWindow(QMainWindow):
    """Main server window"""
    
    def __init__(self):
        super().__init__()
        self.setWindowTitle("WebSocket Server")
        self.setGeometry(200, 200, 800, 600)
        
        self.server = None
        
        self.init_ui()
        
    def init_ui(self):
        # Central widget
        central_widget = QWidget()
        self.setCentralWidget(central_widget)
        
        # Main layout
        main_layout = QVBoxLayout(central_widget)
        
        # Server control section
        server_layout = QHBoxLayout()
        
        self.port_input = QLineEdit("8764")
        server_layout.addWidget(QLabel("Port:"))
        server_layout.addWidget(self.port_input)
        
        self.start_btn = QPushButton("Start Server")
        self.start_btn.clicked.connect(self.toggle_server)
        server_layout.addWidget(self.start_btn)
        
        self.status_label = QLabel("Server stopped")
        server_layout.addWidget(self.status_label)
        
        main_layout.addLayout(server_layout)
        
        # Split view for client info and messages
        splitter = QSplitter(Qt.Horizontal)
        
        # Client info
        client_group = QGroupBox("Connected Clients")
        client_layout = QVBoxLayout(client_group)
        
        self.client_list = QTextEdit()
        self.client_list.setReadOnly(True)
        client_layout.addWidget(self.client_list)
        
        splitter.addWidget(client_group)
        
        # Message display
        message_group = QGroupBox("Received Messages")
        message_layout = QVBoxLayout(message_group)
        
        self.message_display = QTextEdit()
        self.message_display.setReadOnly(True)
        message_layout.addWidget(self.message_display)
        
        splitter.addWidget(message_group)
        
        main_layout.addWidget(splitter)
        
    def toggle_server(self):
        """Toggle server start/stop"""
        if self.server is None or not self.server.isRunning():
            # Start server
            port_text = self.port_input.text().strip()
            if not port_text:
                self.status_label.setText("Port is required")
                return
                
            try:
                port = int(port_text)
            except ValueError:
                self.status_label.setText("Invalid port number")
                return
                
            self.server = WebSocketServer(port)
            self.server.server_started.connect(self.handle_server_started)
            self.server.server_error.connect(self.handle_server_error)
            self.server.client_connected.connect(self.handle_client_connected)
            self.server.client_disconnected.connect(self.handle_client_disconnected)
            self.server.message_received.connect(self.handle_message_received)
            self.server.start()
            self.start_btn.setText("Stop Server")
        else:
            # Stop server
            self.server.stop()
            self.server = None
            self.start_btn.setText("Start Server")
            self.status_label.setText("Server stopped")
            self.client_list.clear()
            
    def handle_server_started(self, port):
        """Handle server started event"""
        self.status_label.setText(f"Server running on port {port}")
        
    def handle_server_error(self, error):
        """Handle server error event"""
        self.status_label.setText(error)
        self.start_btn.setText("Start Server")
        self.server = None
        
    def handle_client_connected(self, client_id):
        """Handle client connected event"""
        self.client_list.append(f"Client connected: {client_id}")
        
    def handle_client_disconnected(self, client_id):
        """Handle client disconnected event"""
        self.client_list.append(f"Client disconnected: {client_id}")
        
    def handle_message_received(self, message):
        """Handle received message from client"""
        try:
            # Try to parse as JSON for pretty printing
            data = json.loads(message)
            pretty_message = json.dumps(data, indent=2)
        except json.JSONDecodeError:
            pretty_message = message
        
        self.message_display.append(f"Received:\n{pretty_message}\n")


if __name__ == "__main__":
    app = QApplication(sys.argv)
    window = ServerWindow()
    window.show()
    sys.exit(app.exec_())