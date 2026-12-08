
import asyncio
import json
import os
import secrets
import string
from pathlib import Path

from aiohttp import web

rooms = {}
INDEX_FILE = Path(__file__).with_name("index.html")


def new_game():
    return {
        "boards": [{"cells": [""] * 9, "winner": ""} for _ in range(9)],
        "turn": "X",
        "forcedBoard": 4,
        "moveNumber": 0,
        "history": [],
        "gameOver": False,
        "winner": ""
    }


def get_winner(cells):
    lines = [
        (0, 1, 2), (3, 4, 5), (6, 7, 8),
        (0, 3, 6), (1, 4, 7), (2, 5, 8),
        (0, 4, 8), (2, 4, 6)
    ]
    for a, b, c in lines:
        if cells[a] and cells[a] == cells[b] == cells[c]:
            return cells[a]
    return ""


async def send(websocket, data):
    await websocket.send_str(json.dumps(data))


async def broadcast(room):
    state = {
        "type": "state",
        **room["game"],
        "playerCount": len(room["players"])
    }

    for player in list(room["players"]):
        try:
            await send(player, state)
        except Exception:
            pass


async def handle_message(websocket, message, room, symbol):
    try:
        data = json.loads(message)
    except (json.JSONDecodeError, TypeError):
        await send(websocket, {
            "type": "error",
            "message": "Invalid message"
        })
        return

    game = room["game"]

    if data.get("type") == "move":
        if game["gameOver"] or game["turn"] != symbol:
            return

        board_index = data.get("board")
        cell_index = data.get("cell")

        if type(board_index) is not int or type(cell_index) is not int:
            return

        if not (0 <= board_index < 9 and 0 <= cell_index < 9):
            return

        board = game["boards"][board_index]

        if board["cells"][cell_index] != "":
            return

        if game["forcedBoard"] != -1 and board_index != game["forcedBoard"]:
            return

        board["cells"][cell_index] = symbol

        if not board["winner"]:
            board["winner"] = get_winner(board["cells"])

        game["moveNumber"] += 1

        game["history"].append({
            "number": game["moveNumber"],
            "player": symbol,
            "board": board_index + 1,
            "cell": cell_index + 1
        })

        big_winner = get_winner([
            b["winner"] for b in game["boards"]
        ])

        if big_winner:
            game["gameOver"] = True
            game["winner"] = big_winner
            await broadcast(room)
            return

        game["forcedBoard"] = cell_index

        if all(c != "" for c in game["boards"][cell_index]["cells"]):
            game["forcedBoard"] = -1

        game["turn"] = "O" if symbol == "X" else "X"
        await broadcast(room)

    elif data.get("type") == "restart":
        room["game"] = new_game()
        await broadcast(room)


def room_code():
    return "".join(
        secrets.choice(string.ascii_uppercase + string.digits)
        for _ in range(5)
    )


async def websocket_handler(request):
    websocket = web.WebSocketResponse(heartbeat=30)
    await websocket.prepare(request)

    room = None
    symbol = None

    try:
        first_message = await asyncio.wait_for(
            websocket.receive(), timeout=30
        )

        if first_message.type != web.WSMsgType.TEXT:
            await send(websocket, {
                "type": "error",
                "message": "Invalid first message"
            })
            return websocket

        try:
            data = json.loads(first_message.data)
        except json.JSONDecodeError:
            await send(websocket, {
                "type": "error",
                "message": "Invalid message"
            })
            return websocket

        if data.get("type") == "create":
            code = room_code()

            while code in rooms:
                code = room_code()

            room = {
                "players": {},
                "game": new_game()
            }

            rooms[code] = room
            symbol = "X"
            room["players"][websocket] = symbol

            await send(websocket, {
                "type": "joined",
                "code": code,
                "symbol": symbol
            })

            await broadcast(room)

        elif data.get("type") == "join":
            code = str(data.get("code", "")).upper().strip()
            room = rooms.get(code)

            if room is None:
                await send(websocket, {
                    "type": "error",
                    "message": "Room not found"
                })
                return websocket

            if len(room["players"]) >= 2:
                await send(websocket, {
                    "type": "error",
                    "message": "Room is full"
                })
                return websocket

            symbol = "O"
            room["players"][websocket] = symbol

            await send(websocket, {
                "type": "joined",
                "code": code,
                "symbol": symbol
            })

            await broadcast(room)

            for player in list(room["players"]):
                if player != websocket:
                    await send(player, {"type": "opponent_joined"})

        else:
            await send(websocket, {
                "type": "error",
                "message": "Create or join a room first"
            })
            return websocket

        async for message in websocket:
            if message.type == web.WSMsgType.TEXT:
                await handle_message(
                    websocket, message.data, room, symbol
                )
            elif message.type == web.WSMsgType.ERROR:
                break

    except asyncio.TimeoutError:
        try:
            await send(websocket, {
                "type": "error",
                "message": "Connection timed out"
            })
        except Exception:
            pass

    except Exception as error:
        print("Connection ended:", error)

    finally:
        if room is not None and websocket in room["players"]:
            del room["players"][websocket]

            for player in list(room["players"]):
                try:
                    await send(player, {
                        "type": "opponent_disconnected"
                    })
                except Exception:
                    pass

            for code, existing_room in list(rooms.items()):
                if existing_room is room:
                    del rooms[code]
                    break

    return websocket


async def index_handler(request):
    return web.FileResponse(INDEX_FILE)


def create_app():
    app = web.Application()
    app.router.add_get("/", index_handler)
    app.router.add_get("/ws", websocket_handler)
    return app


if __name__ == "__main__":
    port = int(os.environ.get("PORT", "8000"))

    print("EXTREME X-O SERVER")
    print(f"Listening on port {port}...")
    print("Waiting for players!")

    web.run_app(
        create_app(),
        host="0.0.0.0",
        port=port
    )
