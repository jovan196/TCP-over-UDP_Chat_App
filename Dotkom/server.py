import threading
import random
from features.better_udp_socket import BetterUDPSocket
from features.segment import Segment, SYN, ACK
from collections import deque

SRC_PORT = 41234
clients = {}   # maps client address to a BetterUDPSocket for that client

def broadcast_message(message, sender_addr):
    """
    Send the message to all connected clients except the one with the same IP and port as sender_addr.
    """
    for addr, client_sock in clients.items():
        # Skip the sender
        if addr == sender_addr:
            continue
        try:
            client_sock.send(message)
            print(f"[SERVER] Broadcasted message to {addr}")
        except Exception as e:
            print(f"[SERVER] Broadcast error to {addr}: {e}")

def client_receive(client_sock, client_addr):
    while True:
        try:
            data = client_sock.receive()
            decoded = data.decode()
            print(f"[SERVER] Data from {client_addr}: {decoded}")
            # Only broadcast if the decoded message is not empty.
            if decoded.strip():
                broadcast_message(data, client_addr)  # pass sender's address
            else:
                print(f"[SERVER] Empty message from {client_addr}, not broadcasting.")
        except Exception as e:
            # Check if it's a non-blocking error
            if isinstance(e, socket.error) and e.errno == 10035:
                continue  # No data available currently, so just loop again.
            print(f"[SERVER] Error from {client_addr}: {e}")
            break

def process_handshake(main_sock, initial_data, addr):
    """
    Performs a handshake for a new client using the received initial packet.
    This function mimics your current listen() logic (without binding),
    then returns a new BetterUDPSocket instance dedicated for that client.
    """
    # Unpack the incoming SYN segment.
    syn_seg = Segment.unpack(initial_data)
    if not (syn_seg.flags & SYN):
        raise RuntimeError("Handshake failed: Expected SYN flag")
    client_isn = syn_seg.seq_num

    # Send SYN-ACK
    y = random.randint(0, 2**32 - 1)
    synack_seg = Segment(
        syn_seg.dest_port, syn_seg.src_port,
        seq_num=y, ack_num=client_isn + 1,
        flags=(SYN | ACK)
    )
    main_sock.socket.sendto(synack_seg.pack(), addr)

    # Wait for ACK (using the same underlying socket)
    data, addr2 = main_sock.socket.recvfrom(128)
    ack_seg = Segment.unpack(data)
    if not (ack_seg.flags & ACK) or ack_seg.ack_num != y + 1:
        raise RuntimeError("Handshake failed: Bad ACK")
    
    # Handshake successful. Create a new BetterUDPSocket for this client,
    # reusing the same underlying UDP socket.
    new_sock = BetterUDPSocket(main_sock.socket)
    new_sock.remote_addr = addr
    new_sock.src_port = main_sock.src_port  # use the same server port
    new_sock.dest_port = syn_seg.src_port
    print(f"[BetterUDPSocket] Handshake successful with {addr}!")
    return new_sock

def main():
    main_sock = BetterUDPSocket()
    main_sock.bind(SRC_PORT)
    print(f"[SERVER] Listening on port {SRC_PORT}...")

    while True:
        try:
            data, addr = main_sock.socket.recvfrom(128)
        except TimeoutError:
            continue  # or break, or handle as needed
        except Exception as e:
            print(f"[SERVER] Socket error: {e}")
            continue
        
        if addr not in clients:
            seg = Segment.unpack(data)
        
            if seg.flags & SYN:
                try:
                    client_sock = process_handshake(main_sock, data, addr)
                    clients[addr] = client_sock  # register new client
                    t = threading.Thread(target=client_receive, args=(client_sock, addr), daemon=True)
                    t.start()
                    print(f"[SERVER] New client connected: {addr}")
                except Exception as e:
                    print(f"[SERVER] Handshake error with {addr}: {e}")
            else:
                print(f"[SERVER] Received non-handshake packet from unknown client {addr}")
        # Else: skip processing; let the client thread handle its own packets.

if __name__ == "__main__":
    main()