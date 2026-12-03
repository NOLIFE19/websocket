import asyncio

from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed
from websockets.protocol import State

HOST = "127.0.0.1"
PORT = 8765

clients = {}


async def broadcast(message, *, exclude=None):
    for client in tuple(clients):
        if client is exclude:
            continue

        try:
            await client.send(message)
        except ConnectionClosed:
            
            continue


async def handle_client(websocket):
    try:
        
        first_message = await websocket.recv()
        if not isinstance(first_message, str) or not first_message.strip():
            await websocket.close(code=1008, reason="Username is required")
            return

        username = first_message.strip()
        clients[websocket] = username
        await broadcast(f"{username} joined the chat", exclude=websocket)

        async for message in websocket:
            if not isinstance(message, str):
                await websocket.send("Please send text messages.")
                continue

            if message.startswith("/"):
                command, _, text = message.partition(" ")
                if command == "/echo":
                    await websocket.send(text.upper() if text.strip() else "Usage: /echo <text>")
                elif message == "/users":
                    online_users = [
                        name
                        for client, name in clients.items()
                        if client.state is State.OPEN
                    ]
                    await websocket.send("Online users: " + ", ".join(online_users))
                else:
                    await websocket.send("Unknown command. Use /echo <text> or /users.")
            else:
                prefix = f"[{username}]: "
                text = message.removeprefix(prefix)
                await broadcast(f"{prefix}{text}")

    except ConnectionClosed:
        pass
    finally:
        username = clients.pop(websocket, None)
        if username is not None:
            await broadcast(f"{username} left the chat")


async def main():
    async with serve(handle_client, HOST, PORT) as server:
        print(f"Chat server running on ws://{HOST}:{PORT}", flush=True)
        await server.serve_forever()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        print("\nServer stopped.")
