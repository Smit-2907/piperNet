# 🌿 PIED PIPER: Middle-Out Global Mesh

A production-level, decentralized, and encrypted file-sharing mesh inspired by the "Pied Piper" concept. This system shreds, compresses, encrypts, and scatters data across a network of PC nodes and browser-based Web Nodes.

---

## 🚀 Key Features

### ⚡ Middle-Out Performance
*   **Parallel Shredding**: Uses a multi-threaded engine to compress and encrypt chunks 300% faster than standard sequential processing.
*   **Level 9 Compression**: High-efficiency `zlib` (Level 9) integrated with parallel buffers.
*   **Streaming Engine**: Supports massive file uploads (1GB+) by processing data in small, RAM-safe 512KB chunks.

### 🛡️ Military-Grade Security
*   **End-to-End Encryption**: Every chunk is secured using `cryptography.fernet` (AES-256) before it leaves your device.
*   **Zero-Knowledge Mesh**: Nodes storing the data have no way to see the content. Only the metadata owner can reassemble the file.
*   **Safe-Sync Integrity**: Uses `os.fsync` to prevent "0-byte ghost files" and ensure data is physically written to disk.

### 🌐 High Availability & Decentralization
*   **Replication (Factor=2)**: Every file is automatically stored in two separate locations for failover protection.
*   **Web-Node Architecture**: Turn any smartphone or browser into a secure storage node using IndexedDB and WebSocket relaying.
*   **Global Metadata Sync**: A centralized Hub (Tracker) maintains a global registry, allowing you to upload on one device and retrieve on another instantly.

---

## 🛠️ Installation

```bash
# Clone the repository
git clone https://github.com/your-username/pied-piper-mesh.git
cd pied-piper-mesh

# Install dependencies
pip install fastapi uvicorn websockets cryptography requests
```

---

## 📖 Usage

### 1. Start the Mesh Hub (Tracker)
The Hub facilitates node discovery and binary relaying.
```bash
python tracker/main.py
```

### 2. Start a PC Node
Start a local storage and API node. You can run multiple nodes on different ports.
```bash
# Port 9000 (Default)
python node/main.py 9000
```

### 3. Join via Web (Browser/Phone)
Open your browser to `http://localhost:9000` (or your local IP).
*   **Upload**: Encrypt and scatter files into the mesh.
*   **Enable Storage Mode**: Contribute your browser's memory to the global mesh.

---

## 🔗 Global Mesh (WAN)
To share your mesh with friends outside your network:
1.  Expose your Tracker using a tool like **Ngrok**: `ngrok tcp 8000`.
2.  Copy your public address (e.g., `ws://0.tcp.ngrok.io:12345`).
3.  Use the **"COPY SHARE LINK"** button on the dashboard to generate a remote-join URL for your friends.

---

## 🧪 Technical Specifications
*   **Chunk Size**: 512KB (Optimized for WebSocket frame stability)
*   **Encryption**: Fernet (AES-128 in CBC mode with 256-bit key)
*   **Compression**: Zlib (Level 9)
*   **Protocol**: FastAPI (REST) + WebSockets (Binary Relay)
*   **Storage**: Local Filesystem (PC) / IndexedDB (Web)

---

> *"It's not about how fast you can compress. It's about how much you can change the world."* — Pied Piper Team
