import sqlite3
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from typing import Dict

app = FastAPI()

# Track active online WebSocket connections: {"username": WebSocket}
online_users: Dict[str, WebSocket] = {}

# Initialize Database
def init_db():
    conn = sqlite3.connect("game.db")
    cursor = conn.cursor()
    # Stores pending requests temporarily
    cursor.execute("""
        CREATE TABLE IF NOT EXISTS pending_friend_requests (
            id INTEGER PRIMARY KEY AUTOINCREMENT,
            sender TEXT NOT NULL,
            receiver TEXT NOT NULL
        )
    """)
    conn.commit()
    conn.close()

init_db()

# ---------------------------------------------------------
# 1. SEND FRIEND REQUEST (HTTP Endpoint)
# ---------------------------------------------------------
@app.post("/api/v1/friends/request")
def send_friend_request(sender: str, receiver: str):
    # Option A: If recipient is online right now, deliver instantly via WebSocket
    if receiver in online_users:
        # We use await in async code, or queue a task to deliver instantly
        pass 
    
    # Option B: Recipient is offline, store in temporary pending table
    conn = sqlite3.connect("game.db")
    cursor = conn.cursor()
    cursor.execute(
        "INSERT INTO pending_friend_requests (sender, receiver) VALUES (?, ?)",
        (sender, receiver)
    )
    conn.commit()
    conn.close()
    
    return {"status": "success", "message": "Request queued for offline user."}


# ---------------------------------------------------------
# 2. WEBSOCKET LOG IN & AUTO-FLUSH PENDING REQUESTS
# ---------------------------------------------------------
@app.websocket("/ws/connect/{username}")
async def websocket_connect(websocket: WebSocket, username: str):
    await websocket.accept()
    online_users[username] = websocket
    
    # --- STEP 1: FETCH AND DELIVER PENDING REQUESTS ---
    conn = sqlite3.connect("game.db")
    cursor = conn.cursor()
    
    cursor.execute(
        "SELECT id, sender FROM pending_friend_requests WHERE receiver = ?", 
        (username,)
    )
    pending_requests = cursor.fetchall()
    
    if pending_requests:
        # Send pending requests over WebSocket to the client
        for req_id, sender in pending_requests:
            await websocket.send_json({
                "type": "friend_request",
                "from": sender
            })
        
        # --- STEP 2: DELETE THEM IMMEDIATELY FROM DATABASE ---
        cursor.execute(
            "DELETE FROM pending_friend_requests WHERE receiver = ?", 
            (username,)
        )
        conn.commit()
    
    conn.close()

    # --- STEP 3: LISTEN FOR REAL-TIME CHAT (NOT SAVED TO DB) ---
    try:
        while True:
            data = await websocket.receive_json()
            target_user = data.get("to")
            message = data.get("msg")
            
            # Forward chat message ONLY if target is currently online
            if target_user in online_users:
                await online_users[target_user].send_json({
                    "type": "chat",
                    "from": username,
                    "msg": message
                })
            # If target is offline, chat message is discarded/lost (Privacy First)

    except WebSocketDisconnect:
        if username in online_users:
            del online_users[username]
