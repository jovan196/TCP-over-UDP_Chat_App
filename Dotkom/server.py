import threading
import socket
import random
import json
from datetime import datetime
from features.better_udp_socket import BetterUDPSocket
from features.segment import Segment, SYN, ACK, FIN
from collections import deque

SRC_PORT = 41234
clients = {}   # maps client address to a BetterUDPSocket for that client
client_counter = 1
MIN_PAYLOAD_LEN = 1

def broadcast_message(message):
    """
    Send the provided message to every connected client.
    """
    for addr, client_sock in clients.items():
        try:
            client_sock.send(message)
            print(f"[SERVER] Broadcasted message to: IP {addr[0]}, Port {addr[1]}")
        except Exception as e:
            print(f"[SERVER] Broadcast error to: IP {addr[0]}, Port {addr[1]}: {e}")

def client_receive(client_sock, client_addr):
    while True:
        try:
            data = client_sock.receive()
            if not data:
                continue
            decoded = data.decode(errors='ignore').strip()
            
            try:
                # Parse the JSON formatted message
                msg_obj = json.loads(decoded)
                name = msg_obj.get("name", str(client_addr))
                timestamp = msg_obj.get("timestamp", datetime.now().strftime("%I:%M %p"))
                payload = msg_obj.get("payload", "")
                formatted = f"{name} [{timestamp}]: {payload}"
                if payload != "!disconnect":
                    broadcast_message(formatted.encode())
                else:
                    print(f"[SERVER] Received !disconnect from {client_addr}. Sending end connection message.")
                    client_sock.send(b"<endConnection!!>")

            except Exception as ex:
                # Fallback in case JSON parsing fails
                print(f"[SERVER] Error decoding JSON from {client_addr}: {ex}")
        except Exception as e:
            if isinstance(e, socket.error) and e.errno == 10035:
                continue
            print(f"[SERVER] Error from {client_addr}: {e}")
            break

def process_handshake(main_sock, initial_data, addr):
    global client_counter
    try:
        syn_seg = Segment.unpack(initial_data)
    except Exception as e:
        raise RuntimeError(f"Handshake failed: Cannot unpack initial data: {e}")
    
    if not (syn_seg.flags & SYN):
        raise RuntimeError("Handshake failed: Expected SYN flag")
    client_isn = syn_seg.seq_num

    y = random.randint(0, 2**32 - 1)
    synack_seg = Segment(
        syn_seg.dest_port, syn_seg.src_port,
        seq_num=y, ack_num=client_isn + 1,
        flags=(SYN | ACK)
    )
    try:
        main_sock.socket.sendto(synack_seg.pack(), addr)
    except Exception as e:
        raise RuntimeError(f"Handshake failed: Cannot send SYN-ACK: {e}")
    
    try:
        data, addr2 = main_sock.socket.recvfrom(128)
    except Exception as e:
        raise RuntimeError(f"Handshake failed: Cannot receive ACK: {e}")
    
    try:
        ack_seg = Segment.unpack(data)
    except Exception as e:
        raise RuntimeError(f"Handshake failed: Cannot unpack ACK: {e}")
    
    if not (ack_seg.flags & ACK) or ack_seg.ack_num != y + 1:
        raise RuntimeError("Handshake failed: Bad ACK")
    
    # Handshake successful: create a new BetterUDPSocket for this client.
    new_sock = BetterUDPSocket(main_sock.socket)
    new_sock.remote_addr = addr
    new_sock.src_port = main_sock.src_port  # use the same server port
    new_sock.dest_port = syn_seg.src_port
    new_sock.client_name = f"Client{client_counter}"
    client_counter += 1
    print(f"[BetterUDPSocket] Handshake successful with {addr}! Assigned name: {new_sock.client_name}")
    return new_sock

def main():
    main_sock = BetterUDPSocket()
    main_sock.bind(('10.97.57.237',SRC_PORT))
    print(f"[SERVER] Listening on port {SRC_PORT}...")

    while True:
        try:
            data, addr = main_sock.socket.recvfrom(128)
        except TimeoutError:
            continue
        except Exception as e:
            if isinstance(e, socket.error) and e.errno == 10035:
                # Silently ignore non-blocking errors
                continue
            print(f"[SERVER] Socket error: {e}")
            continue
        
        if addr not in clients:
            try:
                seg = Segment.unpack(data)
            except Exception as e:
                print(f"[SERVER] Error unpacking from {addr}: {e}")
                continue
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
        # Already-connected clients are handled in their own threads.

if __name__ == "__main__":
    main()