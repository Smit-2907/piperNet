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
import base64
import hashlib
from fastapi import FastAPI, UploadFile, File, Form, HTTPException
from fastapi.responses import FileResponse, HTMLResponse
from cryptography.fernet import Fernet
import uvicorn
from concurrent.futures import ThreadPoolExecutor

# Configuration
STORAGE_DIR = "storage"
METADATA_DIR = "metadata"
UPLOAD_DIR = "uploads" # THE SECURE SANDBOX!
DEFAULT_PORT = 9000
CHUNK_SIZE = 512 * 1024  # 512KB
UDP_PORT = 8001
REPLICATION_FACTOR = 2
MAX_WS_SIZE = 10 * 1024 * 1024
MESH_KEY = "pied_piper_v1" # MUST MATCH TRACKER!

# Logging
logging.basicConfig(level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s")
logger = logging.getLogger(__name__)

for d in [STORAGE_DIR, METADATA_DIR, UPLOAD_DIR]:
    if not os.path.exists(d): os.makedirs(d)

app = FastAPI()
discovered_nodes = {}
tracker_address = None
ws_node = None
global_files = []
relay_responses = {}
metadata_responses = {}

@app.get("/", response_class=HTMLResponse)
async def get_ui():
    with open("index.html", "r") as f: return HTMLResponse(content=f.read())

@app.get("/network")
async def get_network():
    return {"nodes": discovered_nodes, "self": NODE_ID, "tracker": tracker_address}

@app.get("/files")
async def get_files():
    local_files = [f.replace(".json", "") for f in os.listdir(METADATA_DIR) if f.endswith(".json")]
    all_files = list(set(local_files + global_files))
    ready = []
    for f in all_files:
        p = os.path.join(STORAGE_DIR, f"safe_{f}")
        if os.path.exists(p) and os.path.getsize(p) > 0: ready.append(f)
    return {"files": all_files, "ready": ready}

@app.post("/api/store")
async def api_store(file_path: str = Form(...)):
    # VULNERABILITY FIX: THE SANDBOX
    abs_path = os.path.abspath(file_path)
    safe_root = os.path.abspath(UPLOAD_DIR)
    if not abs_path.startswith(safe_root):
        raise HTTPException(status_code=403, detail=f"Access Denied: Path outside of {UPLOAD_DIR}")
    
    if not os.path.exists(abs_path):
        raise HTTPException(status_code=404, detail="File not found")
        
    threading.Thread(target=store_file, args=(abs_path, os.path.basename(abs_path))).start()
    return {"message": "Sandbox Storage started..."}

@app.post("/api/upload_and_store")
async def api_upload_and_store(file: UploadFile = File(...)):
    temp_path = os.path.join(UPLOAD_DIR, f"tmp_{int(time.time())}_{file.filename}")
    content = await file.read()
    if not content: raise HTTPException(status_code=400, detail="Empty file")
    with open(temp_path, "wb") as f:
        f.write(content)
        f.flush(); os.fsync(f.fileno())

    def bg(p, n):
        store_file(p, n)
        if os.path.exists(p): os.remove(p)
    threading.Thread(target=bg, args=(temp_path, file.filename)).start()
    return {"message": "Encrypted Upload started..."}

@app.post("/api/retrieve")
async def api_retrieve(filename: str = Form(...)):
    threading.Thread(target=retrieve_file, args=(filename,)).start()
    return {"message": "Retrieval started"}

@app.get("/api/download_ready/{filename}")
async def download_ready(filename: str):
    p = os.path.join(STORAGE_DIR, f"safe_{filename}")
    return FileResponse(p, filename=filename) if os.path.exists(p) else ({"error": "404"}, 404)

@app.post("/upload")
async def receive_chunk(file: UploadFile = File(...)):
    p = os.path.join(STORAGE_DIR, file.filename)
    with open(p, "wb") as f:
        f.write(await file.read())
        f.flush(); os.fsync(f.fileno())
    return {"status": "ok"}

@app.get("/download/{filename}")
async def fetch_chunk(filename: str):
    p = os.path.join(STORAGE_DIR, filename)
    return FileResponse(p) if os.path.exists(p) else ({"error":"404"}, 404)

def store_file(path, oname):
    nodes = list(discovered_nodes.items())
    if not nodes: return
    key = Fernet.generate_key(); fnet = Fernet(key)
    logger.info(f"[SECURE STORE] '{oname}' - Hashing Chunks...")

    chunks = []
    with open(path, "rb") as f:
        while True:
            raw = f.read(CHUNK_SIZE)
            if not raw: break
            chunks.append(raw)

    def dispatch(idx, raw):
        # 1. COMPRESSION & ENCRYPTION
        enc = fnet.encrypt(zlib.compress(raw, level=9))
        # 2. INTEGRITY HASHING (SHA-256)
        chash = hashlib.sha256(enc).hexdigest()
        cname = f"{oname}.p{idx}"
        reps = []
        for r in range(REPLICATION_FACTOR):
            tid, info = nodes[(idx + r) % len(nodes)]
            try:
                if info["type"] == "PC_NODE":
                    requests.post(f"http://{info['address']}/upload", files={"file": (cname, enc)}, timeout=10)
                else:
                    b64 = base64.b64encode(enc).decode()
                    asyncio.run_coroutine_threadsafe(ws_node.send(json.dumps({
                        "type": "relay_store", "target_id": tid, "chunk_name": cname, "data": b64
                    })), loop)
                reps.append({"id": tid, "type": info["type"]})
            except: continue
        return {"name": cname, "reps": reps, "hash": chash}

    with ThreadPoolExecutor(max_workers=4) as ex:
        meta_chunks = list(ex.map(lambda x: dispatch(*x), enumerate(chunks)))

    finfo = {"filename": oname, "key": key.decode(), "chunks": meta_chunks}
    with open(os.path.join(METADATA_DIR, f"{oname}.json"), "w") as mf: json.dump(finfo, mf)
    if ws_node: asyncio.run_coroutine_threadsafe(ws_node.send(json.dumps({"type": "sync_metadata", "file_info": finfo})), loop)
    logger.info(f"[SUCCESS] {oname} distributed safely.")

def retrieve_file(fname):
    meta = None
    mpath = os.path.join(METADATA_DIR, f"{fname}.json")
    if os.path.exists(mpath):
        with open(mpath, "r") as mf: meta = json.load(mf)
    elif ws_node:
        asyncio.run_coroutine_threadsafe(ws_node.send(json.dumps({"type": "get_metadata", "filename": fname})), loop)
        s = time.time()
        while fname not in metadata_responses and time.time() - s < 5: time.sleep(0.1)
        meta = metadata_responses.pop(fname, None)

    if not meta: return
    fnet = Fernet(meta["key"].encode())
    out = os.path.join(STORAGE_DIR, f"safe_{fname}")

    try:
        with open(out, "wb") as f:
            for cinfo in meta["chunks"]:
                data = None
                for rep in cinfo["reps"]:
                    try:
                        raw_enc = None
                        if rep["id"] == NODE_ID:
                            lp = os.path.join(STORAGE_DIR, cinfo["name"])
                            if os.path.exists(lp):
                                with open(lp, "rb") as bf: raw_enc = bf.read()
                        elif rep["type"] == "PC_NODE":
                            r = requests.get(f"http://{discovered_nodes[rep['id']]['address']}/download/{cinfo['name']}", timeout=10)
                            if r.status_code == 200: raw_enc = r.content
                        else:
                            asyncio.run_coroutine_threadsafe(ws_node.send(json.dumps({"type": "relay_retrieve", "target_id": rep["id"], "origin_id": NODE_ID, "chunk_name": cinfo["name"]})), loop)
                            s = time.time()
                            while cinfo["name"] not in relay_responses and time.time() - s < 7: time.sleep(0.1)
                            if cinfo["name"] in relay_responses: raw_enc = base64.b64decode(relay_responses.pop(cinfo["name"]))
                        
                        if raw_enc:
                            # 1. INTEGRITY VERIFICATION (Anti-Poisoning)
                            if hashlib.sha256(raw_enc).hexdigest() == cinfo["hash"]:
                                data = zlib.decompress(fnet.decrypt(raw_enc))
                            else: logger.warning(f"Integrity Check Failed for {cinfo['name']}. Trying backup...")
                        
                        if data:
                            f.write(data); break
                    except: continue
                if not data: raise Exception(f"Chunk Lost: {cinfo['name']}")
            f.flush(); os.fsync(f.fileno())
        logger.info(f"[SUCCESS] {fname} reconstructed and verified.")
    except Exception as e:
        logger.error(f"Retrieve Error: {e}")
        if os.path.exists(out): os.remove(out)

def get_local_ip():
    try:
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80)); ip = s.getsockname()[0]; s.close(); return ip
    except: return "127.0.0.1"

NODE_IP = get_local_ip()
NODE_PORT = int(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_PORT
NODE_ID = f"node_{NODE_IP}_{NODE_PORT}"

def find_tracker():
    global tracker_address
    udp = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    udp.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1); udp.bind(('', UDP_PORT))
    while True:
        try:
            d, _ = udp.recvfrom(1024); m = json.loads(d.decode())
            if m.get("type") == "tracker_discovery":
                tracker_address = f"ws://{m['ip']}:{m['port']}/ws"; break
        except: pass

async def tracker_client():
    global discovered_nodes, ws_node, global_files
    while True:
        try:
            if not tracker_address: await asyncio.sleep(1); continue
            async with websockets.connect(tracker_address, max_size=MAX_WS_SIZE) as ws:
                ws_node = ws
                # 2. AUTHENTICATION HANDSHAKE (Send MESH_KEY)
                await ws.send(json.dumps({
                    "type": "register", "node_id": NODE_ID, 
                    "address": f"{NODE_IP}:{NODE_PORT}", "node_type": "PC_NODE",
                    "secret": MESH_KEY
                }))
                
                async def sync_loop():
                    while True:
                        try:
                            await ws.send(json.dumps({"type": "get_nodes"}))
                            await ws.send(json.dumps({"type": "get_files"}))
                        except: break
                        await asyncio.sleep(5)
                asyncio.create_task(sync_loop())

                while True:
                    m = json.loads(await ws.recv())
                    t = m.get("type")
                    if t == "nodes_list": discovered_nodes = m["nodes"]
                    elif t == "metadata_update": global_files = m["files"]
                    elif t == "metadata_response": metadata_responses[m["metadata"]["filename"]] = m["metadata"]
                    elif t == "relay_response": relay_responses[m["chunk_name"]] = m["data"]
                    elif t == "relay_retrieve":
                        path = os.path.join(STORAGE_DIR, m["chunk_name"])
                        if os.path.exists(path):
                            with open(path, "rb") as f:
                                b64 = base64.b64encode(f.read()).decode()
                                await ws.send(json.dumps({"type":"relay_response", "target_id": m["origin_id"], "chunk_name": m["chunk_name"], "data": b64}))
        except: await asyncio.sleep(5)

if __name__ == "__main__":
    threading.Thread(target=find_tracker, daemon=True).start()
    threading.Thread(target=lambda: uvicorn.run(app, host="0.0.0.0", port=NODE_PORT, log_level="error"), daemon=True).start()
    loop = asyncio.new_event_loop(); asyncio.set_event_loop(loop); loop.run_until_complete(tracker_client())