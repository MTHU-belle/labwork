"""
Practical Work 2 - RPC file transfer: server.

Remote functions (XML-RPC, port 8000):
    upload_file(name: str, text: str) -> str    save the file, return SHA-256 of the saved file
    download_file(name: str) -> str              (go further) return the file as base64 text
"""
import base64
import hashlib
import os
from xmlrpc.server import SimpleXMLRPCServer

HOST = "0.0.0.0"
PORT = 8000
SAVE_DIR = "received"


def sha256_of_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def safe_path(name):
    """Keep only the file name: 'C:/photos/cat.png' -> received/cat.png."""
    name = os.path.basename(name.replace("\\", "/"))
    if not name:
        raise ValueError("empty file name")
    return os.path.join(SAVE_DIR, name)


def upload_file(name, text):
    data = base64.b64decode(text, validate=True)
    os.makedirs(SAVE_DIR, exist_ok=True)
    path = safe_path(name)
    with open(path, "wb") as f:
        f.write(data)
    file_hash = sha256_of_file(path)          # hash what was really saved
    print(f"upload_file: saved {path} ({len(data)} bytes), sha256 {file_hash[:16]}...")
    return file_hash


def download_file(name):
    path = safe_path(name)
    with open(path, "rb") as f:
        data = f.read()
    print(f"download_file: sent {path} ({len(data)} bytes)")
    return base64.b64encode(data).decode("ascii")


if __name__ == "__main__":
    server = SimpleXMLRPCServer((HOST, PORT), allow_none=True, logRequests=False)
    server.register_function(upload_file, "upload_file")
    server.register_function(download_file, "download_file")
    print(f"RPC server on port {PORT}: upload_file, download_file (Ctrl+C to stop)")
    try:
        server.serve_forever()
    except KeyboardInterrupt:
        print("\nServer stopped.")
