import websockets
import asyncio

async def test():
    try:
        async with websockets.connect('ws://localhost:8765') as ws:
            print('Connected successfully')
            await ws.send('{"test": "message"}')
            print('Message sent')
            # 尝试接收响应，如果有的话
            try:
                response = await asyncio.wait_for(ws.recv(), timeout=5)
                print('Received response:', response)
            except asyncio.TimeoutError:
                print('No response received within 5 seconds')
    except Exception as e:
        print('Error:', e)

asyncio.run(test())