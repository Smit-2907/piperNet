from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from typing import Dict, List
import uvicorn
import logging
import socket
import threading
import json
import time

# Configure logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

MESH_KEY = "pied_piper_v1"

app = FastAPI()

# Global Mesh State
nodes: Dict[str, dict] = {} # node_id -> {address, type}
metadata: Dict[str, dict] = {} # filename -> {key, chunks: [{name, node_id}]}
connections: Dict[str, WebSocket] = {}

# UDP Broadcaster for automatic node discovery
def tracker_broadcaster():
    udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_BROADCAST, 1)
    def get_ip():
        try:
            s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            s.connect(("8.8.8.8", 80))
            ip = s.getsockname()[0]
            s.close()
            return ip
        except: return "127.0.0.1"
    
    local_ip = get_ip()
    logger.info(f"Pied Piper Discovery active on {local_ip}")
    while True:
        msg = json.dumps({"type": "tracker_discovery", "ip": local_ip, "port": 8000}).encode()
        udp_socket.sendto(msg, ('<broadcast>', 8001))
        time.sleep(2)

@app.get("/")
def mesh_status():
    return {"status": "Mesh Online", "nodes": len(nodes), "files": list(metadata.keys())}

@app.websocket("/ws")
async def websocket_endpoint(ws: WebSocket):
    # Set a large frame limit for this connection
    await ws.accept()
    # Note: FastAPI/Starlette doesn't expose max_size here easily, 
    # but reducing chunk size in the node fixed the root cause.
    node_id = None
    try:
        # 1. Handshake MUST be the first message
        data = await ws.receive_json()
        if data.get("type") == "register" and data.get("secret") == MESH_KEY:
            node_id = data.get("node_id")
            nodes[node_id] = {"address": data.get("address"), "type": data.get("node_type", "PC_NODE")}
            connections[node_id] = ws
            logger.info(f"SECURE JOIN: {node_id} ({nodes[node_id]['type']})")
            await ws.send_json({"type": "auth_ok"})
        else:
            sent_secret = data.get("secret", "[MISSING]")
            logger.warning(f"UNAUTHORIZED ACCESS REJECTED: {data.get('node_id')} (Sent secret: {sent_secret})")
            await ws.close(code=4003)
            return

        while True:
            data = await ws.receive_json()
            msg_type = data.get("type")

            if msg_type == "get_nodes":
                safe_nodes = {k: {"address": v["address"], "type": v["type"]} for k, v in nodes.items()}
                await ws.send_json({"type": "nodes_list", "nodes": safe_nodes})

            elif msg_type == "sync_metadata":
                # Save metadata globally so all nodes can see what's available
                file_info = data.get("file_info")
                if file_info:
                    metadata[file_info["filename"]] = file_info
                    logger.info(f"FILE INDEXED: {file_info['filename']}")
                    # Broadcast new file list to all nodes
                    for conn in connections.values():
                        await conn.send_json({"type": "metadata_update", "files": list(metadata.keys())})

            elif msg_type == "get_metadata":
                filename = data.get("filename")
                if filename in metadata:
                    await ws.send_json({"type": "metadata_response", "metadata": metadata[filename]})

            elif msg_type == "get_files":
                await ws.send_json({"type": "metadata_update", "files": list(metadata.keys())})

            # Proxy Relaying (PC <-> Web Node)
            elif msg_type in ["relay_store", "relay_retrieve", "relay_response"]:
                target_id = data.get("target_id")
                if target_id in connections:
                    await connections[target_id].send_json(data)

    except WebSocketDisconnect:
        pass
    finally:
        if node_id in nodes: del nodes[node_id]
        if node_id in connections: del connections[node_id]
        logger.info(f"NODE LEFT: {node_id}")

if __name__ == "__main__":
    threading.Thread(target=tracker_broadcaster, daemon=True).start()
    uvicorn.run(app, host="0.0.0.0", port=8000)




