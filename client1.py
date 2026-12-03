import asyncio
from contextlib import suppress

from websockets.asyncio.client import connect
from websockets.exceptions import ConnectionClosed

SERVER_URL = "ws://127.0.0.1:8765"


async def receive_messages(websocket):
    async for message in websocket:
        print(f"\n{message}", flush=True)


async def chat(username):
    async with connect(SERVER_URL) as websocket:
        await websocket.send(username)
        receive_task = asyncio.create_task(receive_messages(websocket))

        try:
            while True:
                message = (await asyncio.to_thread(input, "> ")).strip()

                if message.lower() == "exit" or receive_task.done():
                    break
                if not message:
                    continue

                # Send commands as typed so the server can recognize the slash.
                if message.startswith("/"):
                    await websocket.send(message)
                else:
                    await websocket.send(f"[{username}]: {message}")
        finally:
            receive_task.cancel()
            with suppress(asyncio.CancelledError):
                await receive_task


def main():
    try:
        username = input("Enter your username: ").strip()
        while not username:
            username = input("Enter your username: ").strip()

        asyncio.run(chat(username))
    except (EOFError, KeyboardInterrupt):
        print("\nGoodbye!")
    except ConnectionClosed:
        print("\nConnection closed.")
    except OSError as error:
        print(f"Could not connect to the chat server: {error}")


if __name__ == "__main__":
    main()
