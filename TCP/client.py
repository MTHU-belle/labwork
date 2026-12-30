"""
Practical Work 1 - TCP file transfer: client (sender).

Usage:  python client.py [server_ip] [file_path]
        (asks for them if they are not given)
"""
import base64
import hashlib
import os
import socket
import sys

PORT = 5000
RECV_SIZE = 4096


def main():
    server_ip = sys.argv[1] if len(sys.argv) > 1 else input("Enter server IP address: ")
    file_path = sys.argv[2] if len(sys.argv) > 2 else input("Enter file path: ")

    # read the file, hash it, encode it to base64
    with open(file_path, "rb") as f:
        data = f.read()
    file_hash = hashlib.sha256(data).hexdigest()
    text = base64.b64encode(data)                       # bytes, never contains b"\n"
    name = os.path.basename(file_path).encode("utf-8")

    client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        client_socket.connect((server_ip, PORT))

        # send the file name, hash and text, separated by "\n"
        client_socket.sendall(name + b"\n" + file_hash.encode("ascii") + b"\n" + text)

        # "nothing more to send": close the sending side only,
        # the socket can still receive the result
        client_socket.shutdown(socket.SHUT_WR)

        result = client_socket.recv(RECV_SIZE).decode("ascii")
        print(f"Sent {name.decode()} ({len(data)} bytes, {len(text)} base64 chars)")
        print(f"SHA-256: {file_hash}")
        print(f"Server says: {result or 'no answer'}")
        return 0 if result == "OK" else 1
    except ConnectionError as e:
        print(f"Connection problem: {e}")
        return 1
    finally:
        client_socket.close()


if __name__ == "__main__":
    sys.exit(main())
