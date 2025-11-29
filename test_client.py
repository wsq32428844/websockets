import asyncio
import websockets
import json

async def test_websocket():
    uri = "ws://localhost:8764"
    try:
        async with websockets.connect(uri) as websocket:
            print("Connected to server")
            
            # 测试发送JSON数据
            test_data = {
                "action": "test",
                "message": "Hello from test client"
            }
            await websocket.send(json.dumps(test_data))
            print(f"Sent: {json.dumps(test_data)}")
            
            # 等待响应
            response = await websocket.recv()
            print(f"Received: {response}")
            
            # 测试发送嵌套JSON
            nested_data = {
                "action": "nested_test",
                "data": {
                    "key1": "value1",
                    "key2": 42,
                    "key3": {"nested": "value"}
                }
            }
            await websocket.send(json.dumps(nested_data))
            print(f"Sent: {json.dumps(nested_data)}")
            
            # 等待响应
            response = await websocket.recv()
            print(f"Received: {response}")
            
    except websockets.exceptions.ConnectionClosed:
        print("Connection closed by server")
    except Exception as e:
        print(f"Connection failed: {e}")

if __name__ == "__main__":
    asyncio.run(test_websocket())