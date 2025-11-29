import sys
import json
from PyQt5.QtWidgets import (
    QApplication, QMainWindow, QWidget, QVBoxLayout, QHBoxLayout,
    QLabel, QLineEdit, QPushButton, QComboBox, QTreeWidget,
    QTreeWidgetItem, QSplitter, QTextEdit, QGroupBox
)
from PyQt5.QtCore import Qt, QThread, pyqtSignal
import websockets
import asyncio


class JsonObjectBuilder(QWidget):
    """A widget for building JSON objects with nested support"""
    
    def __init__(self):
        super().__init__()
        self.init_ui()
        
    def init_ui(self):
        # Main layout
        main_layout = QVBoxLayout()
        
        # Key-Value input section
        kv_layout = QHBoxLayout()
        
        self.key_input = QLineEdit()
        self.key_input.setPlaceholderText("Key name")
        kv_layout.addWidget(QLabel("Key:"))
        kv_layout.addWidget(self.key_input)
        
        self.value_input = QLineEdit()
        self.value_input.setPlaceholderText("Value")
        kv_layout.addWidget(QLabel("Value:"))
        kv_layout.addWidget(self.value_input)
        
        self.type_combo = QComboBox()
        self.type_combo.addItems(["string", "int", "json"])
        kv_layout.addWidget(QLabel("Type:"))
        kv_layout.addWidget(self.type_combo)
        
        self.add_btn = QPushButton("Add Key-Value")
        self.add_btn.clicked.connect(self.add_key_value)
        kv_layout.addWidget(self.add_btn)
        
        main_layout.addLayout(kv_layout)
        
        # JSON tree view
        self.json_tree = QTreeWidget()
        self.json_tree.setHeaderLabel("JSON Structure")
        self.json_tree.itemDoubleClicked.connect(self.edit_item)
        main_layout.addWidget(self.json_tree)
        
        # JSON output
        self.json_output = QTextEdit()
        self.json_output.setReadOnly(True)
        main_layout.addWidget(self.json_output)
        
        self.setLayout(main_layout)
        
    def add_key_value(self):
        key = self.key_input.text().strip()
        value = self.value_input.text().strip()
        value_type = self.type_combo.currentText()
        
        if not key:
            return
            
        # Determine the parent item (current selected item or root if none)
        parent_item = self.json_tree.currentItem() or QTreeWidgetItem(self.json_tree)
        
        # If parent doesn't have children yet, create a new parent for json type
        if value_type == "json":
            json_item = QTreeWidgetItem(parent_item, [key, "json", ""])
            # Add a dummy item to indicate it can have children
            QTreeWidgetItem(json_item, ["", "", ""])
        else:
            # Convert value to appropriate type
            if value_type == "int":
                try:
                    value = int(value)
                except ValueError:
                    value = 0
            
            QTreeWidgetItem(parent_item, [key, value_type, str(value)])
        
        # Clear input fields
        self.key_input.clear()
        self.value_input.clear()
        
        # Update JSON output
        self.update_json_output()
        
    def edit_item(self, item, column):
        # Only allow editing value column
        if column != 2:
            return
            
        # Get current value and type
        current_value = item.text(2)
        value_type = item.text(1)
        
        # For json type, don't edit directly, let user add children
        if value_type == "json":
            return
            
        # Create a line edit for editing
        edit = QLineEdit(self)
        edit.setText(current_value)
        edit.editingFinished.connect(lambda: self.save_edit(item, edit))
        
        # Set the line edit as the item's widget
        self.json_tree.setItemWidget(item, 2, edit)
        edit.setFocus()
        
    def save_edit(self, item, edit):
        # Get the new value
        new_value = edit.text().strip()
        value_type = item.text(1)
        
        # Convert to appropriate type
        if value_type == "int":
            try:
                new_value = int(new_value)
            except ValueError:
                new_value = 0
        
        # Update the item
        item.setText(2, str(new_value))
        
        # Remove the line edit
        self.json_tree.setItemWidget(item, 2, None)
        
        # Update JSON output
        self.update_json_output()
        
    def get_json_structure(self, parent_item=None):
        """Recursively build JSON structure from tree items"""
        json_obj = {}
        
        # If no parent, start from root
        if parent_item is None:
            parent_item = self.json_tree.invisibleRootItem()
        
        # Iterate through all child items
        for i in range(parent_item.childCount()):
            item = parent_item.child(i)
            key = item.text(0)
            value_type = item.text(1)
            value = item.text(2)
            
            # Skip dummy items
            if not key:
                continue
            
            if value_type == "json":
                # Recursively get nested JSON
                nested_json = self.get_json_structure(item)
                if nested_json:
                    json_obj[key] = nested_json
            elif value_type == "int":
                # Convert to integer
                json_obj[key] = int(value) if value else 0
            else:  # string
                json_obj[key] = value
        
        return json_obj
        
    def update_json_output(self):
        """Update the JSON output text area"""
        json_obj = self.get_json_structure()
        if json_obj:
            self.json_output.setText(json.dumps(json_obj, indent=2))
        else:
            self.json_output.clear()


class WebSocketClient(QThread):
    """WebSocket client thread"""
    message_received = pyqtSignal(str)
    connection_status = pyqtSignal(bool, str)
    
    def __init__(self, host, port):
        super().__init__()
        self.host = host
        self.port = port
        self.uri = f"ws://{host}:{port}"
        self.websocket = None
        self.loop = asyncio.new_event_loop()
        
    def run(self):
        """Run the WebSocket client in a separate thread"""
        asyncio.set_event_loop(self.loop)
        try:
            self.loop.run_until_complete(self.connect())
            self.loop.run_forever()
        except Exception as e:
            # This is just a fallback in case something goes wrong
            self.connection_status.emit(False, f"Unexpected error: {str(e)}")
        
    async def connect(self):
        """Connect to WebSocket server"""
        try:
            self.websocket = await websockets.connect(self.uri)
            self.connection_status.emit(True, f"Connected to {self.uri}")
            await self.listen()
        except websockets.exceptions.ConnectionClosed:
            self.connection_status.emit(False, "Connection closed")
        except Exception as e:
            self.connection_status.emit(False, f"Connection failed: {str(e)}")
            
    async def listen(self):
        """Listen for incoming messages"""
        try:
            while True:
                message = await self.websocket.recv()
                self.message_received.emit(message)
        except websockets.exceptions.ConnectionClosed:
            self.connection_status.emit(False, "Connection closed")
            
    async def send_message(self, message):
        """Send a message to the server"""
        if self.websocket and self.websocket.open:
            await self.websocket.send(message)
            return True
        return False
        
    def close(self):
        """Close the WebSocket connection"""
        if self.websocket and self.websocket.open:
            asyncio.run_coroutine_threadsafe(self.websocket.close(), self.loop)
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.wait()


class ClientWindow(QMainWindow):
    """Main client window"""
    
    def __init__(self):
        super().__init__()
        self.setWindowTitle("WebSocket Client")
        self.setGeometry(100, 100, 800, 600)
        
        self.client = None
        
        self.init_ui()
        
    def init_ui(self):
        # Central widget
        central_widget = QWidget()
        self.setCentralWidget(central_widget)
        
        # Main layout
        main_layout = QVBoxLayout(central_widget)
        
        # Connection section
        connection_layout = QHBoxLayout()
        
        self.host_input = QLineEdit("localhost")
        connection_layout.addWidget(QLabel("Host:"))
        connection_layout.addWidget(self.host_input)
        
        self.port_input = QLineEdit("8764")
        connection_layout.addWidget(QLabel("Port:"))
        connection_layout.addWidget(self.port_input)
        
        self.connect_btn = QPushButton("Connect")
        self.connect_btn.clicked.connect(self.toggle_connection)
        connection_layout.addWidget(self.connect_btn)
        
        self.status_label = QLabel("Disconnected")
        connection_layout.addWidget(self.status_label)
        
        main_layout.addLayout(connection_layout)
        
        # Split view for JSON builder and output
        splitter = QSplitter(Qt.Horizontal)
        
        # JSON builder widget
        self.json_builder = JsonObjectBuilder()
        splitter.addWidget(self.json_builder)
        
        # Message output
        message_group = QGroupBox("Message Output")
        message_layout = QVBoxLayout(message_group)
        
        self.message_output = QTextEdit()
        self.message_output.setReadOnly(True)
        message_layout.addWidget(self.message_output)
        
        splitter.addWidget(message_group)
        
        main_layout.addWidget(splitter)
        
        # Send button
        self.send_btn = QPushButton("Send JSON")
        self.send_btn.clicked.connect(self.send_json)
        self.send_btn.setEnabled(False)
        main_layout.addWidget(self.send_btn)
        
    def toggle_connection(self):
        """Toggle connection to server"""
        if self.client is None or not self.client.isRunning():
            # Connect to server
            host = self.host_input.text().strip()
            port = self.port_input.text().strip()
            
            if not host or not port:
                self.status_label.setText("Host and port are required")
                return
                
            try:
                port = int(port)
            except ValueError:
                self.status_label.setText("Invalid port number")
                return
                
            self.client = WebSocketClient(host, port)
            self.client.connection_status.connect(self.update_connection_status)
            self.client.message_received.connect(self.handle_received_message)
            self.client.start()
            self.connect_btn.setText("Disconnect")
        else:
            # Disconnect from server
            self.client.close()
            self.client = None
            self.connect_btn.setText("Connect")
            self.send_btn.setEnabled(False)
            self.status_label.setText("Disconnected")
            
    def update_connection_status(self, connected, message):
        """Update connection status"""
        self.status_label.setText(message)
        self.send_btn.setEnabled(connected)
        if not connected:
            # Reset the client reference so we can try connecting again
            self.client = None
            self.connect_btn.setText("Connect")
        
    def handle_received_message(self, message):
        """Handle received message from server"""
        try:
            # Try to parse as JSON for pretty printing
            data = json.loads(message)
            pretty_message = json.dumps(data, indent=2)
        except json.JSONDecodeError:
            pretty_message = message
        
        self.message_output.append(f"Received: {pretty_message}")
        
    def send_json(self):
        """Send JSON message to server"""
        json_obj = self.json_builder.get_json_structure()
        if not json_obj:
            self.message_output.append("Error: No JSON data to send")
            return
            
        try:
            json_str = json.dumps(json_obj)
            # Send message in a separate async task
            asyncio.run_coroutine_threadsafe(
                self.client.send_message(json_str), 
                self.client.loop
            )
            self.message_output.append(f"Sent: {json_str}")
        except Exception as e:
            self.message_output.append(f"Error sending message: {str(e)}")


if __name__ == "__main__":
    app = QApplication(sys.argv)
    window = ClientWindow()
    window.show()
    sys.exit(app.exec_())