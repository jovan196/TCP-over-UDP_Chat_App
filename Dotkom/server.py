# server.py
import socket
import threading
import queue
import hashlib
import struct

class Server:
    def __init__(self, ip, port):
        self.server_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.server_socket.bind((ip, port))
        self.clients = {}
        self.message_queue = queue.Queue()
        print(f"[Server] Listening on {ip}:{port}")

    def checksum(self, data):
        return hashlib.md5(data).digest()

    def listen(self):
        while True:
            packet, addr = self.server_socket.recvfrom(4096)
            if addr not in self.clients:
                self.clients[addr] = {'seq': 0}
            self.message_queue.put((packet, addr))

    def handle_messages(self):
        while True:
            if not self.message_queue.empty():
                packet, addr = self.message_queue.get()
                header = packet[:12]
                data = packet[12:]
                seq, ack, chk = struct.unpack('!II4s', header)

                if chk != self.checksum(data)[:4]:
                    print(f"[Server] Checksum mismatch from {addr}, ignoring.")
                    continue

                print(f"[Server] Received from {addr}: {data.decode()} (SEQ={seq})")
                self.clients[addr]['seq'] += 1
                ack_packet = struct.pack('!II4s', seq, self.clients[addr]['seq'], self.checksum(b'ACK')[:4]) + b'ACK'
                self.server_socket.sendto(ack_packet, addr)
                # Broadcast to all
                for client in self.clients:
                    if client != addr:
                        self.server_socket.sendto(packet, client)

if __name__ == '__main__':
    server = Server('0.0.0.0', 9999)
    threading.Thread(target=server.listen).start()
    threading.Thread(target=server.handle_messages).start()
