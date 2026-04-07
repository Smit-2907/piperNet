from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from typing import Dict
import uvicorn
import logging
import socket
import threading
import json
import time

# Configure logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

app = FastAPI()
nodes: Dict[str, dict] = {}  # node_id -> {address, type, ws}
connections: Dict[str, WebSocket] = {}

# UDP Broadcaster for automatic discovery
def tracker_broadcaster():
    udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        local_ip = s.getsockname()[0]
        s.close()
    except: local_ip = "127.0.0.1"

    while True:
        message = json.dumps({"type": "tracker_discovery", "ip": local_ip, "port": 8000}).encode()
        udp_socket.sendto(message, ('<broadcast>', 8001))
        time.sleep(2)

@app.get("/")
def home():
    return {"status": "Pied Piper Relay Active", "active_nodes": list(nodes.keys())}

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    await ws.accept()
    node_id = None
    try:
        while True:
            data = await ws.receive_json()
            msg_type = data.get("type")

            if msg_type == "register":
                node_id = data.get("node_id")
                nodes[node_id] = {
                    "address": data.get("address"),
                    "type": data.get("node_type", "PC_NODE")
                }
                connections[node_id] = ws
                logger.info(f"REGISTER [{nodes[node_id]['type']}]: {node_id}")

            elif msg_type == "get_nodes":
                # Return node info but strip out the WS objects
                node_list = {k: {"address": v["address"], "type": v["type"]} for k,v in nodes.items()}
                await ws.send_json({"type": "nodes_list", "nodes": node_list})

            # RELAY LOGIC: Forward messages between nodes
            elif msg_type in ["relay_store", "relay_retrieve", "relay_response"]:
                target_id = data.get("target_id")
                if target_id in connections:
                    # Forward the entire data packet to the target node's websocket
                    await connections[target_id].send_json(data)

    except WebSocketDisconnect:
        if node_id in nodes: del nodes[node_id]
        if node_id in connections: del connections[node_id]
    finally:
        if node_id in nodes: del nodes[node_id]
        if node_id in connections: del connections[node_id]

if __name__ == "__main__":
    threading.Thread(target=tracker_broadcaster, daemon=True).start()
    uvicorn.run(app, host="0.0.0.0", port=8000)


