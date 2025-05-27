#!/usr/bin/env python3
"""
server.py  –  Chat-room server berbasis BetterUDPSocket (reliable-UDP).

Alur:
 1. Bind ke port, jadi daemon yg menerima koneksi.
 2. Untuk tiap klien yg connect, lakukan handshake 3-way.
 3. Tukar display-name.
 4. Loop: terima pesan klien (heartbeat, chat, perintah).
 5. Kirim history (≤20 baris) saat heartbeat.
 6. Kick klien yg idle >30s.
"""

from __future__ import annotations
import argparse
import logging
import os
import queue
import random
import socket
import threading
import time

from features.better_udp_socket import BetterUDPSocket
from features.segment import Segment, SYN, ACK

# --------------------------------------------------------------------------- #
#  CLI
# --------------------------------------------------------------------------- #
_cli = argparse.ArgumentParser(description="Reliable-UDP chat server")
_cli.add_argument("-p", "--port", type=int, default=41234, help="listen port")
_cli.add_argument("--kill-pass", default="byebye", help="password for !kill")
args = _cli.parse_args()

# --------------------------------------------------------------------------- #
#  Logging
# --------------------------------------------------------------------------- #
logging.basicConfig(
    level=logging.DEBUG,
    format="[%(asctime)s][%(levelname)s] %(message)s",
    datefmt="%H:%M:%S"
)

# --------------------------------------------------------------------------- #
#  Global state
# --------------------------------------------------------------------------- #
GLOBAL_SOCKET = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
GLOBAL_SOCKET.settimeout(1.0)
GLOBAL_SOCKET.bind(("0.0.0.0", args.port))

# clients[addr] = {"send_func": callable, "name": str, "last_hb": float, "packet_queue": queue}
clients = {}
history = []
lock = threading.RLock()

# Packet routing
packet_queues = {}  # addr -> queue for that client


# --------------------------------------------------------------------------- #
#  Broadcast
# --------------------------------------------------------------------------- #
def broadcast(message: str, exclude=None) -> None:
    """Kirim pesan ke semua klien aktif."""
    logging.debug(f"Broadcasting message: '{message}' (exclude={exclude})")
    history.append(message)
    if len(history) > 20:
        history.pop(0)
    
    logging.debug(f"History now has {len(history)} messages")
    
    with lock:
        client_count = len(clients)
        logging.debug(f"Broadcasting to {client_count} clients")
        for addr, info in list(clients.items()):
            if addr == exclude:
                continue
            try:
                info["send_func"](message.encode())
                logging.debug(f"Sent broadcast to {addr}")
            except Exception as e:
                logging.warning(f"Failed to send broadcast to {addr}: {e}")


# --------------------------------------------------------------------------- #
#  Client handler
# --------------------------------------------------------------------------- #
def handle_client(addr: tuple, syn_seg: Segment, client_queue: queue.Queue) -> None:
    """Handle single client connection through complete lifecycle."""
    
    # Use the pre-created packet queue (no need to create it here)
    try:
        # --- 1. Complete handshake (SYN-ACK + wait for ACK) -------------------
        syn_ack = Segment(
            src_port=args.port,
            dest_port=syn_seg.src_port,
            seq_num=random.randint(0, 65535),
            ack_num=syn_seg.seq_num + 1,
            flags=SYN | ACK
        )
        GLOBAL_SOCKET.sendto(syn_ack.pack(), addr)
        logging.info(f"Sent SYN-ACK to {addr}")
        
        # Wait for final ACK to complete handshake
        ack_received = False
        start_time = time.time()
        while time.time() - start_time < 5.0:  # 5 second timeout
            try:
                raw, seg = client_queue.get(timeout=0.1)
                if seg.flags & ACK and seg.ack_num == syn_ack.seq_num + 1:
                    ack_received = True
                    break
                else:
                    logging.debug("Invalid ACK from %s: expected ack_num=%d, got %d", 
                                addr, syn_ack.seq_num + 1, seg.ack_num)
            except queue.Empty:
                continue
                
        if not ack_received:
            logging.warning("Timeout waiting for final ACK from %s", addr)
            return

        logging.info(f"Handshake complete with {addr}")

        # --- 2. Communication helper functions ----------------------------
        server_seq = syn_ack.seq_num + 1  # Track server sequence number
        
        def send_to_client(data: bytes):
            """Send data to client using simple segment"""
            nonlocal server_seq
            seg = Segment(
                src_port=args.port,
                dest_port=syn_seg.src_port,
                seq_num=server_seq,
                payload=data
            )
            GLOBAL_SOCKET.sendto(seg.pack(), addr)
            server_seq += len(data)  # Update sequence number
            logging.debug(f"Sent segment to {addr}: seq_num={seg.seq_num}, payload_len={len(data)}")
            
        def receive_from_client() -> bytes:
            """Receive data from specific client with timeout"""
            start_time = time.time()
            while time.time() - start_time < 10.0:  # 10 second timeout
                try:
                    raw, seg = client_queue.get(timeout=0.1)
                    # Return payload data from any segment that's not a handshake SYN
                    if seg.payload and not (seg.flags & SYN):
                        logging.debug(f"Received segment from {addr}: flags={seg.flags}, payload='{seg.payload.decode()}'")
                        
                        # Send ACK for this segment (like BetterUDPSocket expects)
                        ack_num = seg.seq_num + len(seg.payload)
                        ack = Segment(args.port, syn_seg.src_port, ack_num=ack_num, flags=ACK)
                        GLOBAL_SOCKET.sendto(ack.pack(), addr)
                        
                        return seg.payload
                except queue.Empty:
                    continue
                    
            raise RuntimeError("Timeout receiving from client")

        # --- 3. Pertukaran nama -----------------------------------------------
        send_to_client(b"NAME?")
        try:
            name_raw = receive_from_client()
        except Exception as e:
            logging.warning("Failed to receive name from %s: %s", addr, e)
            return
            
        name = name_raw.decode().strip() or f"User{random.randint(1000, 9999)}"
        if name.upper() == "SERVER":
            name = f"User{random.randint(1000, 9999)}"

        logging.info(f"Processing name exchange for {addr}: name='{name}'")

        # Create client info with send function
        client_info = {
            "send_func": send_to_client, 
            "name": name, 
            "last_hb": time.time()
        }
        
        with lock:
            clients[addr] = client_info
        
        logging.info(f"Broadcasting join message for {name}")
        broadcast(f"SERVER - {name} has joined!")

        # --- 4. Loop pesan -----------------------------------------------------
        while True:
            try:
                data = receive_from_client()
            except Exception:
                break  # assume disconnect
            text = data.decode()

            # heartbeat
            if text == "<heartbeat>":
                with lock:
                    clients[addr]["last_hb"] = time.time()
                history_text = "\n".join(history[-20:])
                logging.debug(f"Sending history to {addr}: {len(history)} total messages, history_text='{history_text}'")
                send_to_client(history_text.encode())
                continue

            # perintah khusus
            if text.startswith("!disconnect"):
                break

            if text.startswith("!kill "):
                _, pw = text.split(maxsplit=1)
                if pw == args.kill_pass:
                    broadcast("SERVER - shutting down")
                    os._exit(0)
                else:
                    send_to_client(b"Wrong password")
                continue

            if text.startswith("!change "):
                _, newname = text.split(maxsplit=1)
                with lock:
                    old = clients[addr]["name"]
                    clients[addr]["name"] = newname
                broadcast(f"SERVER - {old} changed name to {newname}")
                continue

            # pesan normal
            user = clients[addr]["name"]
            broadcast(f"{user}: {text}")

    except Exception as e:
        logging.warning("Error in client handler for %s: %s", addr, str(e))
    finally:
        # --- 5. Cleanup --------------------------------------------------------
        with lock:
            info = clients.pop(addr, None)
            packet_queues.pop(addr, None)
        if info:
            broadcast(f"SERVER - {info['name']} has disconnected")
        
        logging.info("Connection closed %s", addr)


# --------------------------------------------------------------------------- #
#  Heartbeat monitor
# --------------------------------------------------------------------------- #
def heartbeat_monitor() -> None:
    """Kick klien yang idle >30 s."""
    while True:
        now = time.time()
        with lock:
            for addr, info in list(clients.items()):
                if now - info["last_hb"] > 30:
                    nm = info["name"]
                    del clients[addr]
                    broadcast(f"SERVER - {nm} was kicked (idle)")
        time.sleep(1)


# --------------------------------------------------------------------------- #
#  Packet dispatcher
# --------------------------------------------------------------------------- #
def packet_dispatcher() -> None:
    """Single thread that receives all packets and routes them appropriately."""
    logging.info("Packet dispatcher started")
    while True:
        try:
            raw, addr = GLOBAL_SOCKET.recvfrom(1024)
            logging.debug(f"Received packet from {addr}")
        except socket.timeout:
            continue

        try:
            seg = Segment.unpack(raw)
        except Exception as e:
            logging.warning(f"Invalid packet from {addr}: {e}")
            continue

        # If it's a SYN packet (new connection), handle it directly
        if seg.flags & SYN and not (seg.flags & ACK):
            logging.info(f"Accepting SYN connection from {addr}")
            # Create packet queue BEFORE starting thread to avoid race condition
            client_queue = queue.Queue(maxsize=100)
            with lock:
                packet_queues[addr] = client_queue
            threading.Thread(
                target=handle_client, args=(addr, seg, client_queue), daemon=True
            ).start()
        else:
            # Route packet to existing client's queue
            with lock:
                if addr in packet_queues:
                    try:
                        packet_queues[addr].put((raw, seg), block=False)
                    except queue.Full:
                        logging.warning(f"Packet queue full for {addr}, dropping packet")
                else:
                    logging.debug(f"No queue for {addr}, dropping packet with flags={seg.flags}")


# --------------------------------------------------------------------------- #
#  Accept SYN (now replaced by packet_dispatcher)
# --------------------------------------------------------------------------- #
def accept_connections() -> None:
    """Deprecated - functionality moved to packet_dispatcher"""
    pass


# --------------------------------------------------------------------------- #
#  Main entry
# --------------------------------------------------------------------------- #
if __name__ == "__main__":
    print(f"[SERVER] Starting chat-room on port {args.port}")
    threading.Thread(target=packet_dispatcher, daemon=True).start()
    threading.Thread(target=heartbeat_monitor, daemon=True).start()
    print(f"[SERVER] Chat-room listening on port {args.port}")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n[SERVER] Shutting down...")
        GLOBAL_SOCKET.close()
