"""
Practical Work 1 - TCP file transfer: server (receiver).

Protocol (one TCP connection per file):
    client -> server : <file name>\n<sha256 hex>\n<base64 text>
    client           : shutdown(SHUT_WR)   = "nothing more to send"
    server -> client : "OK" or "ERROR"

'\n' never appears in base64 text, in a hex hash, or in a file name,
so the server can cut the stream at the first two '\n'.
"""
import base64
import hashlib
import os
import socket

HOST = "0.0.0.0"          # listen on all interfaces
PORT = 5000
RECV_SIZE = 4096
SAVE_DIR = "received"     # separate folder: client and server can share one machine


def sha256_of_file(path):
    h = hashlib.sha256()
    with open(path, "rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def receive_all(conn):
    """recv() until the client says it has finished (recv returns b"")."""
    pieces = []
    while True:
        piece = conn.recv(RECV_SIZE)
        if not piece:              # empty piece: the client called shutdown()
            break
        pieces.append(piece)
    return b"".join(pieces)


def handle_client(conn):
    buffer = receive_all(conn)

    # separate buffer into file name, hash and text
    try:
        name, expected_hash, text = buffer.split(b"\n", 2)
        name = os.path.basename(name.decode("utf-8"))   # never trust a path from the network
        expected_hash = expected_hash.decode("ascii")
        data = base64.b64decode(text, validate=True)
    except (ValueError, UnicodeDecodeError) as e:
        print(f"Bad message ({len(buffer)} bytes): {e}")
        conn.sendall(b"ERROR")
        return

    os.makedirs(SAVE_DIR, exist_ok=True)
    path = os.path.join(SAVE_DIR, name or "unnamed")
    with open(path, "wb") as f:
        f.write(data)

    # hash the SAVED file, not the received text
    actual_hash = sha256_of_file(path)
    result = "OK" if actual_hash == expected_hash else "ERROR"
    print(f"Saved {path} ({len(data)} bytes), sha256 {actual_hash[:16]}... -> {result}")
    conn.sendall(result.encode("ascii"))


def start_server():
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_socket.bind((HOST, PORT))
    server_socket.listen(1)

    local_ip = socket.gethostbyname(socket.gethostname())
    print(f"Server listening on {local_ip}:{PORT}")
    print("Share this IP with your partner!")

    try:
        conn, addr = server_socket.accept()   # accept one client, receive one file
        print(f"Connected by {addr}")
        with conn:
            handle_client(conn)
    except KeyboardInterrupt:
        print("\nServer stopped.")
    finally:
        server_socket.close()


if __name__ == "__main__":
    start_server()
