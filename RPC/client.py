"""
Practical Work 2 - RPC file transfer: client.

Usage:  python client.py [server_ip] [file_path]            upload a file
        python client.py <server_ip> --download <name>     (go further) get a file back
"""
import base64
import hashlib
import os
import sys
import xmlrpc.client

PORT = 8000
DOWNLOAD_DIR = "downloaded"


def upload(proxy, file_path):
    with open(file_path, "rb") as f:
        data = f.read()
    text = base64.b64encode(data).decode("ascii")    # bytes -> str for XML

    remote_hash = proxy.upload_file(file_path, text)  # blocked until the server returns
    local_hash = hashlib.sha256(data).hexdigest()

    print(f"Uploaded {os.path.basename(file_path)} ({len(data)} bytes)")
    print(f"local  SHA-256: {local_hash}")
    print(f"remote SHA-256: {remote_hash}")
    ok = local_hash == remote_hash
    print("OK" if ok else "ERROR")
    return ok


def download(proxy, name):
    data = base64.b64decode(proxy.download_file(name))
    os.makedirs(DOWNLOAD_DIR, exist_ok=True)
    path = os.path.join(DOWNLOAD_DIR, os.path.basename(name))
    with open(path, "wb") as f:
        f.write(data)
    print(f"Downloaded {path} ({len(data)} bytes), sha256 {hashlib.sha256(data).hexdigest()}")
    return True


def main():
    server_ip = sys.argv[1] if len(sys.argv) > 1 else input("Enter server IP address: ")
    proxy = xmlrpc.client.ServerProxy(f"http://{server_ip}:{PORT}/", allow_none=True)
    try:
        if len(sys.argv) > 3 and sys.argv[2] == "--download":
            ok = download(proxy, sys.argv[3])
        else:
            file_path = sys.argv[2] if len(sys.argv) > 2 else input("Enter file path: ")
            ok = upload(proxy, file_path)
    except xmlrpc.client.Fault as e:          # exception raised inside the server function
        print(f"Server error: {e.faultString}")
        ok = False
    except ConnectionError as e:
        print(f"Connection problem: {e}")
        ok = False
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
