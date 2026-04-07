import asyncio
import websockets
import json
import socket
import logging
import threading
import os
import requests
import sys
import zlib
import time
from fastapi import FastAPI, UploadFile, File, Form
from fastapi.responses import FileResponse, HTMLResponse
from cryptography.fernet import Fernet # Requires: pip install cryptography
import uvicorn

# Configuration
STORAGE_DIR = "storage"
METADATA_DIR = "metadata"
DEFAULT_PORT = 9000
CHUNK_SIZE = 1 * 1024 * 1024  # 1MB
UDP_PORT = 8001

# Logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

# Directory Setup
for d in [STORAGE_DIR, METADATA_DIR]:
    if not os.path.exists(d): os.makedirs(d)

app = FastAPI()
discovered_nodes = {}
tracker_address = None

@app.get("/", response_class=HTMLResponse)
async def get_ui():
    with open("index.html", "r") as f: return HTMLResponse(content=f.read())

@app.get("/network")
async def get_network():
    return {"nodes": discovered_nodes, "self": NODE_ID, "tracker": tracker_address}

@app.get("/files")
async def get_files():
    # Return both metadata list and which files are ready in storage/safe_
    meta_files = [f.replace(".json", "") for f in os.listdir(METADATA_DIR) if f.endswith(".json")]
    ready_files = []
    for mf in meta_files:
        if os.path.exists(os.path.join(STORAGE_DIR, f"safe_{mf}")):
            ready_files.append(mf)
    
    return {"files": meta_files, "ready": ready_files}

@app.post("/api/upload_and_store")
async def api_upload_and_store(file: UploadFile = File(...)):
    # Save the uploaded file temporarily so store_file can read it
    temp_path = os.path.join(STORAGE_DIR, f"temp_{file.filename}")
    with open(temp_path, "wb") as f:
        f.write(await file.read())
    
    # Store it in the mesh (background thread)
    def store_and_cleanup(path):
        store_file(path)
        if os.path.exists(path): os.remove(path)

    threading.Thread(target=store_and_cleanup, args=(temp_path,)).start()
    return {"message": "Upload complete, mesh distribution started"}

@app.post("/api/store")
async def api_store(file_path: str = Form(...)):
    threading.Thread(target=store_file, args=(file_path,)).start()
    return {"message": "Storage started"}

@app.post("/api/retrieve")
async def api_retrieve(filename: str = Form(...)):
    # Run retrieval in a background thread
    def reconstruct_task(fname):
        result_path = retrieve_file(fname)
        # Notify is optional, but for now we'll just log
        logger.info(f"Reconstruction Task for {fname} finished.")

    threading.Thread(target=reconstruct_task, args=(filename,)).start()
    return {"message": "Retrieval process started"}

@app.get("/api/download_ready/{filename}")
async def download_ready(filename: str):
    # This endpoint allows the browser to actually download the safe reconstructed file
    safe_name = f"safe_{filename}"
    file_path = os.path.join(STORAGE_DIR, safe_name)
    if os.path.exists(file_path):
        return FileResponse(file_path, filename=filename) # Force original filename
    return {"error": "File not yet ready or not found"}, 404

@app.post("/upload")
async def upload_file(file: UploadFile = File(...)):
    file_path = os.path.join(STORAGE_DIR, file.filename)
    with open(file_path, "wb") as f: f.write(await file.read())
    return {"message": "OK"}

@app.get("/download/{filename}")
async def download_file(filename: str):
    file_path = os.path.join(STORAGE_DIR, filename)
    return FileResponse(file_path) if os.path.exists(file_path) else ({"error": "404"}, 404)

def get_local_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except: return "127.0.0.1"

NODE_IP = get_local_ip()
NODE_PORT = int(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_PORT
NODE_ID = f"node_{NODE_IP}_{NODE_PORT}"

def find_tracker():
    global tracker_address
    udp_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    udp_socket.bind(('', UDP_PORT))
    logger.info("Scanning for Pied Piper Tracker...")
    while True:
        data, addr = udp_socket.recvfrom(1024)
        msg = json.loads(data.decode())
        if msg.get("type") == "tracker_discovery":
            tracker_address = f"ws://{msg['ip']}:{msg['port']}/ws"
            logger.info(f"Tracker found at {tracker_address}")
            break

import base64

# Global relay state
relay_responses = {} # chunk_name -> data

def store_file(file_path):
    if not os.path.exists(file_path): return
    filename = os.path.basename(file_path)
    nodes_list = list(discovered_nodes.items()) # List of (id, info)
    if not nodes_list: return

    key = Fernet.generate_key()
    fnet = Fernet(key)
    logger.info(f"Securing '{filename}'...")
    chunks_meta = []
    
    with open(file_path, "rb") as f:
        idx = 0
        while True:
            raw_data = f.read(CHUNK_SIZE)
            if not raw_data: break
            
            processed_data = fnet.encrypt(zlib.compress(raw_data))
            chunk_name = f"{filename}.p{idx}"
            target_id, target_info = nodes_list[idx % len(nodes_list)]
            
            try:
                if target_info["type"] == "PC_NODE":
                    temp_path = os.path.join(STORAGE_DIR, chunk_name)
                    with open(temp_path, "wb") as cf: cf.write(processed_data)
                    with open(temp_path, "rb") as cf:
                        requests.post(f"http://{target_info['address']}/upload", files={"file": (chunk_name, cf)})
                    os.remove(temp_path)
                else:
                    # RELAY TO WEB NODE
                    b64_data = base64.b64encode(processed_data).decode()
                    asyncio.run_coroutine_threadsafe(
                        ws_node.send(json.dumps({
                            "type": "relay_store", "target_id": target_id, 
                            "chunk_name": chunk_name, "data": b64_data
                        })), loop
                    )
                
                chunks_meta.append({"name": chunk_name, "node_id": target_id, "type": target_info["type"]})
                idx += 1
            except: pass

    with open(os.path.join(METADATA_DIR, f"{filename}.json"), "w") as mf:
        json.dump({"filename": filename, "key": key.decode(), "chunks": chunks_meta}, mf)
    logger.info(f"'{filename}' distributed.")

def retrieve_file(filename):
    meta_path = os.path.join(METADATA_DIR, f"{filename}.json")
    if not os.path.exists(meta_path): return
    with open(meta_path, "r") as mf: meta = json.load(mf)
    
    fnet = Fernet(meta["key"].encode())
    logger.info(f"Decrypting {filename}...")
    
    out_path = os.path.join(STORAGE_DIR, f"safe_{filename}")
    with open(out_path, "wb") as out_f:
        for chunk in meta["chunks"]:
            try:
                chunk_name = chunk["name"]
                node_id = chunk["node_id"]
                node_type = chunk.get("type", "PC_NODE")
                
                if node_type == "PC_NODE":
                    node_addr = discovered_nodes[node_id]["address"]
                    resp = requests.get(f"http://{node_addr}/download/{chunk_name}")
                    encrypted_data = resp.content
                else:
                    # FETCH FROM WEB NODE VIA RELAY
                    asyncio.run_coroutine_threadsafe(
                        ws_node.send(json.dumps({
                            "type": "relay_retrieve", "target_id": node_id, 
                            "origin_id": NODE_ID, "chunk_name": chunk_name
                        })), loop
                    )
                    # Wait for response
                    start_t = time.time()
                    while chunk_name not in relay_responses and time.time() - start_t < 10:
                        time.sleep(0.1)
                    
                    if chunk_name in relay_responses:
                        encrypted_data = base64.b64decode(relay_responses.pop(chunk_name))
                    else:
                        raise Exception("Web Node Timeout")

                data = zlib.decompress(fnet.decrypt(encrypted_data))
                out_f.write(data)
            except Exception as e: 
                logger.error(f"Retrieve error: {e}")
                return
    logger.info(f"Retrieved safely to: {out_path}")

ws_node = None # Global websocket reference

async def tracker_client():
    global discovered_nodes, ws_node
    while True:
        try:
            if not tracker_address: await asyncio.sleep(1); continue
            async with websockets.connect(tracker_address) as ws:
                ws_node = ws
                await ws.send(json.dumps({
                    "type": "register", "node_id": NODE_ID, 
                    "address": f"{NODE_IP}:{NODE_PORT}", "node_type": "PC_NODE"
                }))
                while True:
                    await ws.send(json.dumps({"type": "get_nodes"}))
                    msg = json.loads(await ws.recv())
                    if msg.get("type") == "nodes_list":
                        discovered_nodes = msg.get("nodes", {})
                    elif msg.get("type") == "relay_response":
                        relay_responses[msg["chunk_name"]] = msg["data"]
                    await asyncio.sleep(5)
        except: await asyncio.sleep(5)

if __name__ == "__main__":
    threading.Thread(target=find_tracker, daemon=True).start()
    threading.Thread(target=lambda: uvicorn.run(app, host="0.0.0.0", port=NODE_PORT, log_level="error"), daemon=True).start()
    
    loop = asyncio.new_event_loop()
    loop.run_until_complete(tracker_client())


