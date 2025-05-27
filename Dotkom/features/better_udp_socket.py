import socket
import random
from .flow_control import GoBackNSender, GoBackNReceiver
from .segment import Segment, SYN, ACK, MAX_PAYLOAD_SIZE, MAX_HEADER_SIZE

class BetterUDPSocket:
    """
    Reliable UDP socket with TCP-like features (three-way handshake,
    Go-Back-N segmentation, graceful teardown).
    """
    MTU = 128
    HEADER_SIZE = MAX_HEADER_SIZE
    PAYLOAD_SIZE = MAX_PAYLOAD_SIZE

    def __init__(self, udp_socket=None, timeout: float = 5.0, window_size: int = 4):
        # Underlying UDP socket
        self.socket = udp_socket or socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.socket.settimeout(timeout)

        # TCP-like parameters
        self.timeout = timeout
        self.window = window_size

        # Connection metadata
        self.src_port = None
        self.dest_port = None
        self.remote_addr = None
        self.connected = False

    # ------------------ CLIENT API ------------------
    def connect(self, server_addr, src_port, dest_port):
        self.src_port = src_port
        self.dest_port = dest_port
        self.remote_addr = server_addr
        self.socket.bind(('0.0.0.0', src_port))

        client_isn = random.getrandbits(32)
        # Send SYN
        syn = Segment(src_port, dest_port, seq_num=client_isn, flags=SYN)
        self.socket.sendto(syn.pack(), server_addr)

        # Await SYN-ACK
        data, addr = self.socket.recvfrom(self.HEADER_SIZE)
        synack = Segment.unpack(data)
        if not (synack.flags & SYN and synack.flags & ACK) or synack.ack_num != client_isn + 1:
            raise RuntimeError("Handshake failed: invalid SYN-ACK")
        server_isn = synack.seq_num

        # Send final ACK
        ack = Segment(src_port, dest_port,
                      seq_num=client_isn + 1,
                      ack_num=server_isn + 1,
                      flags=ACK)
        self.socket.sendto(ack.pack(), server_addr)

        self.connected = True
        return client_isn

    # ------------------ SERVER API ------------------
    def listen(self, port):
        self.src_port = port
        self.socket.bind(('0.0.0.0', port))

        # Await SYN
        data, client_addr = self.socket.recvfrom(self.HEADER_SIZE + self.PAYLOAD_SIZE)
        syn = Segment.unpack(data)
        if not (syn.flags & SYN):
            raise RuntimeError("Expected SYN")
        client_isn = syn.seq_num

        # Send SYN-ACK
        server_isn = random.getrandbits(32)
        synack = Segment(port, syn.src_port,
                         seq_num=server_isn,
                         ack_num=client_isn + 1,
                         flags=SYN | ACK)
        self.socket.sendto(synack.pack(), client_addr)

        # Await ACK
        data, addr = self.socket.recvfrom(self.HEADER_SIZE)
        ack = Segment.unpack(data)
        if not (ack.flags & ACK) or ack.ack_num != server_isn + 1:
            raise RuntimeError("Handshake failed: invalid final ACK")

        self.remote_addr = client_addr
        self.dest_port = syn.src_port
        self.connected = True
        return client_isn

    # ------------------ SEND ------------------
    def send(self, data: bytes):
        if not self.connected:
            raise RuntimeError("Socket not connected")
        sender = GoBackNSender(
            self.socket,
            self.remote_addr,
            window_size=self.window,
            timeout=self.timeout
        )
        sender.send_data(data, self.src_port, self.dest_port)    # ------------------ RECEIVE ------------------
    def receive(self) -> bytes:
        """
        Simple receive: read one segment, verify checksum, send ACK, return payload.
        """
        if not self.connected:
            raise RuntimeError("Socket not connected")
        
        max_retries = 3
        for attempt in range(max_retries):
            try:
                # receive raw segment
                raw, addr = self.socket.recvfrom(self.HEADER_SIZE + self.PAYLOAD_SIZE)
                seg = Segment.unpack(raw)
                
                # checksum verify
                if not seg.verify_checksum():
                    if attempt == max_retries - 1:
                        raise RuntimeError("Checksum verification failed after retries")
                    continue
                
                # send ACK for this segment
                ack_num = seg.seq_num + len(seg.payload)
                ack = Segment(self.src_port, self.dest_port, ack_num=ack_num, flags=ACK)
                self.socket.sendto(ack.pack(), addr)
                return seg.payload
                
            except Exception as e:
                if attempt == max_retries - 1:
                    raise
        
        raise RuntimeError("Failed to receive after all retries")

    # ------------------ CLOSE ------------------
    def close(self):
        if self.connected:
            fin = Segment(self.src_port, self.dest_port, flags=ACK)
            self.socket.sendto(fin.pack(), self.remote_addr)
        self.socket.close()
        self.connected = False

    # ------------ SERVER-HANDSHAKE HELPER ------------
    def _complete_server_handshake(self, syn_seg, client_addr, server_isn):
        original_to = self.socket.gettimeout()
        self.socket.settimeout(self.timeout)
        try:
            data, addr = self.socket.recvfrom(self.HEADER_SIZE)
        except socket.timeout:
            self.socket.settimeout(original_to)
            raise RuntimeError("Timeout awaiting final ACK")
        self.socket.settimeout(original_to)

        if addr != client_addr:
            raise RuntimeError("ACK from wrong client")
        ack = Segment.unpack(data)
        if not (ack.flags & ACK) or ack.ack_num != server_isn + 1:
            raise RuntimeError("Invalid final ACK")

        self.remote_addr = client_addr
        self.src_port = syn_seg.dest_port
        self.dest_port = syn_seg.src_port
        self.connected = True
        return
