import socket
import struct

host = '127.0.0.1'
port = 5000

client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
client_socket.connect((host, port))
packed_data = struct.pack('if5s', 42, 3.14, b'halo!')

client_socket.send(packed_data)
data = client_socket.recv(1024).decode()
print("Server:", data)

client_socket.close()
