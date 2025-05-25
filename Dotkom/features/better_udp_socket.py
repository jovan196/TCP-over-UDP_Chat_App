import socket
import random
from .flow_control import *
from .segment import Segment, SYN, ACK, MAX_PAYLOAD_SIZE, MAX_HEADER_SIZE

class BetterUDPSocket:
    MTU = 128
    HEADER_SIZE = MAX_HEADER_SIZE
    PAYLOAD_SIZE = MAX_PAYLOAD_SIZE

    def __init__(self, udp_socket=None):

        if udp_socket:
            self.socket = udp_socket
        else:
            self.socket = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        # buat shared socket later
        
        self.src_port = None
        self.dest_port = None
        self.remote_addr = None
        self.connected = False

    # ============================== CONNECT ( CLIENT ) ===============================
    def connect(self, server_addr, src_port, dest_port):
        x = random.randint(0, 2**32 - 1)


        print(f"[CONNECT DEBUG] Sending SYN: seq={x}, src_port={src_port}, dest_port={dest_port}, flags={SYN}") 

        # Send SYN
        syn_seg = Segment(src_port, dest_port, seq_num=x, flags=SYN)
        self.socket.sendto(syn_seg.pack(), server_addr)

        # Wait for SYN-ACK
        data, addr = self.socket.recvfrom(128)
        synack_seg = Segment.unpack(data)

        print(f"[CLIENT] Received SYN-ACK: from={addr}, seq={synack_seg.seq_num}, ack={synack_seg.ack_num}, flags={synack_seg.flags}")
        

        if not (synack_seg.flags & SYN and synack_seg.flags & ACK):
            raise RuntimeError("Handshake failed (no SYN+ACK)")
        y = synack_seg.seq_num
        if synack_seg.ack_num != x + 1:
            raise RuntimeError("Handshake failed (bad ack_num)")

        # Send ACK
        ack_seg = Segment(src_port, dest_port, seq_num=x+1, ack_num=y+1, flags=ACK)

        print(f"[CLIENT] Sending ACK: seq={x+1}, ack={y+1}, flags={ACK}")
        self.socket.sendto(ack_seg.pack(), server_addr)

        # Connection Esstablished
        self.connected = True
        self.remote_addr = server_addr
        self.src_port = src_port
        self.dest_port = dest_port
        print(f"[CLIENT] Handshake successful with ({server_addr}:{dest_port})")
        return x 

    # ============================== LISTEN ( SERVER ) ===============================
    def listen(self, port):
        self.src_port = port
        self.socket.bind(('0.0.0.0', port))
        print(f"[BetterUDPSocket] Listening on 0.0.0.0:{port} for handshake...")

        # Wait for SYN
        data, client_addr = self.socket.recvfrom(128)
        syn_seg = Segment.unpack(data)
        client_isn = syn_seg.seq_num
        if not (syn_seg.flags & SYN):
            raise RuntimeError("Handshake failed: No SYN received")

        # Send SYN-ACK
        y =  random.randint(0, 2**32 - 1)
        synack_seg = Segment(
            syn_seg.dest_port, syn_seg.src_port,
            seq_num=y, ack_num=client_isn + 1,
            flags=SYN | ACK
        )
        self.socket.sendto(synack_seg.pack(), client_addr)

        # Wait for ACK
        data, addr = self.socket.recvfrom(128)
        ack_seg = Segment.unpack(data)
        if not (ack_seg.flags & ACK):
            raise RuntimeError("Handshake failed: No ACK received")
        if ack_seg.ack_num != y + 1:
            raise RuntimeError("Handshake failed: Bad ack_num")

        # Connection established
        self.remote_addr = client_addr
        self.connected = True
        self.dest_port = syn_seg.src_port  
        print(f"[BetterUDPSocket] Handshake successful with {client_addr}!")
        return client_isn

    # ============================== SEND ===============================
    def send(self, data):
        if not self.connected or not self.remote_addr:
            raise RuntimeError("Socket not connected")
        print(f"[BetterUDPSocket] Sending data: {data.decode()}")
        sender = GoBackNSender(self.socket, self.remote_addr)
        sender.send_data(data, self.src_port, self.dest_port)

    # ============================== RECEIVE ===============================
    def receive(self):
        if not self.connected:
            raise RuntimeError("Socket not connected")
        receiver = GoBackNReceiver(self.socket, self.remote_addr)
        data = receiver.receive_data(self.src_port, self.dest_port)
        return data

    # ============================== CLOSE ===============================
    def close(self):
        self.socket.close()


    # ============================== HELPER ===============================
    def _complete_server_handshake(self, syn_seg, client_addr, server_isn):
        y = server_isn
        try:
            original_timeout = self.socket.gettimeout()
            self.socket.settimeout(5.0)

            # Wait for ACK
            data, addr = self.socket.recvfrom(128)
            if addr != client_addr:
                print(f"[SERVER] Unexpected ACK from {addr} instead of {client_addr}")
                raise RuntimeError("ACK from wrong client")


            self.socket.settimeout(original_timeout)
        except socket.timeout:
            print(f"[DEBUG] Timeout waiting for final ACK from {client_addr} during handshake.")
            raise RuntimeError("Invalid handshake: Timeout waiting for client's ACK")
        except Exception as e:
            print(f"[DEBUG] Error receiving final ACK from {client_addr}: {e}")
            raise RuntimeError(f"Invalid handshake: Error receiving client's ACK - {e}")
        

        ack = Segment.unpack(data)
        print(f"[DEBUG] Received final segment from {addr}. Flags={ack.flags}, Seq={ack.seq_num}, Ack={ack.ack_num}")
        
        
        if not (ack.flags & ACK) or ack.ack_num != y + 1:
            print(f"[DEBUG] Handshake failed with {client_addr}. Expected ACK flag and ACK num {y+1}. Got flags={ack.flags}, ack_num={ack.ack_num}.")
            raise RuntimeError("Invalid handshake")

        # Set socket state
        self.remote_addr = client_addr
        self.src_port = syn_seg.dest_port
        self.dest_port = syn_seg.src_port
        self.connected = True

        print(f"[BetterUDPSocket] Handshake with {client_addr} successful.")
        return syn_seg.seq_num
