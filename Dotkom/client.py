# client.py
import socket
import threading
import hashlib
import struct
import sys
from datetime import datetime

class Client:
    def __init__(self, server_ip, server_port, name):
        self.name = name
        self.server_addr = (server_ip, server_port)
        self.client_socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.client_socket.bind(('', 0))  
        self.seq = 0
        self.ack = 0
        print(f"[Client] Connected as {self.name}")

        # Kirim notifikasi join
        self.send_raw(f"/join {self.name}")

    def checksum(self, data):
        return hashlib.md5(data).digest()

    def send_raw(self, msg):
        data = msg.encode()
        chk = self.checksum(data)[:4]
        packet = struct.pack('!II4s', self.seq, self.ack, chk) + data
        self.client_socket.sendto(packet, self.server_addr)
        self.seq += 1

    def send_message(self):
        while True:
            msg = input("Enter text message: ")
            if msg.strip():
                self.send_raw(f"{self.name}: {msg}")

    def receive_messages(self):
        while True:
            packet, _ = self.client_socket.recvfrom(4096)
            header = packet[:12]
            data = packet[12:]
            seq, ack, chk = struct.unpack('!II4s', header)
            if chk == self.checksum(data)[:4]:
                now = datetime.now().strftime("%I:%M %p").lstrip("0")
                print(f"\n{data.decode()} [{now}]\n")
            else:
                print("[Warning] Checksum mismatch.")

if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument("ip")
    parser.add_argument("-p", type=int, required=True)
    parser.add_argument("-name", required=True)
    args = parser.parse_args()

    client = Client(args.ip, args.p, args.name)
    threading.Thread(target=client.receive_messages, daemon=True).start()
    client.send_message()
