import socket
from .handshake import client_handshake, server_handshake
from .flow_control import SlidingWindowSender, SlidingWindowReceiver

class BetterUDPSocket:
    MTU = 128
    # Segment header is 18 bytes, payload is 64 bytes (from your Segment class)
    HEADER_SIZE = 18
    PAYLOAD_SIZE = 64

    def __init__(self, udp_socket=None):
        if udp_socket:
            self.socket = udp_socket
        else:
            self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.connected = False
        self.remote_addr = None
        self.src_port = None
        self.dest_port = None

    def connect(self, ip_address, port, src_port, dest_port):
        """
        Perform 3-way handshake as client.
        """
        self.remote_addr = (ip_address, port)
        self.src_port = src_port
        self.dest_port = dest_port
        print("[BetterUDPSocket] Initiating handshake as client...")
        if client_handshake(self.socket, self.remote_addr, src_port, dest_port):
            self.connected = True
            print("[BetterUDPSocket] Handshake successful!")
        else:
            raise RuntimeError("Handshake failed")

    def listen(self, src_port, dest_port):
        """
        Listen for handshake as server.
        """
        self.src_port = src_port
        self.dest_port = dest_port
        print("[BetterUDPSocket] Waiting for handshake as server...")
        success, client_addr = server_handshake(self.socket)
        if success:
            self.remote_addr = client_addr
            self.connected = True
            print(f"[BetterUDPSocket] Handshake successful with {client_addr}!")
        else:
            raise RuntimeError("Handshake failed")

    def send(self, data):
        """
        Send data reliably using sliding window.
        """
        if not self.connected or not self.remote_addr:
            raise RuntimeError("Socket not connected")
        print(f"[BetterUDPSocket] Sending data: {data!r}")
        sender = SlidingWindowSender(self.socket, self.remote_addr)
        sender.send_data(data, self.src_port, self.dest_port)
        print("[BetterUDPSocket] Data sent.")

    def receive(self):
        """
        Receive data reliably using sliding window.
        """
        if not self.connected:
            raise RuntimeError("Socket not connected")
        print("[BetterUDPSocket] Receiving data...")
        receiver = SlidingWindowReceiver(self.socket)
        data = receiver.receive_data(self.src_port, self.dest_port)
        print(f"[BetterUDPSocket] Data received: {data!r}")
        return data

    def close(self):
        self.socket.close()
        print("[BetterUDPSocket] Socket closed.")