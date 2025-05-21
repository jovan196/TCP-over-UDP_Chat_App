import socket
import struct

host = '127.0.0.1'
port = 5000

server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.bind((host, port))
server_socket.listen(1)  # Listen for 1 connection
print("Server listening...")

conn, addr = server_socket.accept()
print(f"Connected by {addr}")
conn.settimeout(5)

data = conn.recv(13)  
if data:
    num, fl, msg = struct.unpack('if5s', data)
    print("Received:", num, fl, msg.decode())

    # Send response
    conn.send("Hello, client".encode())

conn.close()
server_socket.close()
