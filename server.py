import asyncio
import json
import secrets
import string

from websockets.asyncio.server import serve

rooms = {}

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
    await websocket.send(json.dumps(data))

async def broadcast(room):
    state = {"type": "state", **room["game"], "playerCount": len(room["players"])}
    for player in list(room["players"]):
        try:
            await send(player, state)
        except Exception:
            pass

async def handle_message(websocket, message, room, symbol):
    try:
        data = json.loads(message)
    except json.JSONDecodeError:
        await send(websocket, {"type": "error", "message": "Invalid message"})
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

        # Keep the first winner of a mini-board, but leave its empty cells playable.
        if not board["winner"]:
            board["winner"] = get_winner(board["cells"])

        game["moveNumber"] += 1
        game["history"].append({
            "number": game["moveNumber"],
            "player": symbol,
            "board": board_index + 1,
            "cell": cell_index + 1
        })

        big_winner = get_winner([b["winner"] for b in game["boards"]])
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
    return "".join(secrets.choice(string.ascii_uppercase + string.digits) for _ in range(5))

async def handler(websocket):
    room = None
    symbol = None
    try:
        message = await asyncio.wait_for(websocket.recv(), timeout=30)
        data = json.loads(message)

        if data.get("type") == "create":
            code = room_code()
            while code in rooms:
                code = room_code()
            room = {"players": {}, "game": new_game()}
            rooms[code] = room
            symbol = "X"
            room["players"][websocket] = symbol
            await send(websocket, {"type": "joined", "code": code, "symbol": symbol})
            await broadcast(room)

        elif data.get("type") == "join":
            code = str(data.get("code", "")).upper().strip()
            room = rooms.get(code)
            if room is None:
                await send(websocket, {"type": "error", "message": "Room not found"})
                return
            if len(room["players"]) >= 2:
                await send(websocket, {"type": "error", "message": "Room is full"})
                return
            symbol = "O"
            room["players"][websocket] = symbol
            await send(websocket, {"type": "joined", "code": code, "symbol": symbol})
            await broadcast(room)
            for player in list(room["players"]):
                if player != websocket:
                    await send(player, {"type": "opponent_joined"})

        else:
            await send(websocket, {"type": "error", "message": "Create or join a room first"})
            return

        async for message in websocket:
            await handle_message(websocket, message, room, symbol)

    except Exception as error:
        print("Connection ended:", error)
    finally:
        if room is not None and websocket in room["players"]:
            del room["players"][websocket]
            for player in list(room["players"]):
                try:
                    await send(player, {"type": "opponent_disconnected"})
                except Exception:
                    pass
            for code, existing_room in list(rooms.items()):
                if existing_room is room:
                    del rooms[code]
                    break

async def main():
    print("EXTREME X-O SERVER")
    print("Listening on port 8765...")
    print("Waiting for players!")
    async with serve(handler, "0.0.0.0", 8765):
        await asyncio.Future()

if __name__ == "__main__":
    asyncio.run(main())
