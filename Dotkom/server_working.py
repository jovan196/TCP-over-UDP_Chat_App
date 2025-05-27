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
    level=logging.INFO,
    format="[%(asctime)s][%(levelname)s] %(message)s",
    datefmt="%H:%M:%S"
)

# --------------------------------------------------------------------------- #
#  Global state
# --------------------------------------------------------------------------- #
GLOBAL_SOCKET = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
GLOBAL_SOCKET.settimeout(1.0)
GLOBAL_SOCKET.bind(("0.0.0.0", args.port))

# clients[addr] = {"send_func": callable, "name": str, "last_hb": float}
clients = {}
history = []
lock = threading.RLock()


# --------------------------------------------------------------------------- #
#  Broadcast
# --------------------------------------------------------------------------- #
def broadcast(message: str, exclude=None) -> None:
    """Kirim pesan ke semua klien aktif."""
    history.append(message)
    if len(history) > 20:
        history.pop(0)
    
    with lock:
        for addr, info in list(clients.items()):
            if addr == exclude:
                continue
            try:
                info["send_func"](message.encode())
            except Exception:
                pass


# --------------------------------------------------------------------------- #
#  Client handler
# --------------------------------------------------------------------------- #
def handle_client(addr: tuple, syn_seg: Segment) -> None:
    """Handle single client connection through complete lifecycle."""
    logging.info(f"Handshake complete with {addr}")
    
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
            original_timeout = GLOBAL_SOCKET.gettimeout()
            GLOBAL_SOCKET.settimeout(0.1)
            
            data, recv_addr = GLOBAL_SOCKET.recvfrom(1024)
            GLOBAL_SOCKET.settimeout(original_timeout)
            
            if recv_addr == addr:
                try:
                    seg = Segment.unpack(data)
                    if seg.flags & ACK and seg.ack_num == syn_ack.seq_num + 1:
                        ack_received = True
                        break
                except Exception as e:
                    logging.debug("Invalid ACK from %s: %s", addr, e)
                    continue
                    
        except socket.timeout:
            continue
            
    if not ack_received:
        logging.warning("Timeout waiting for final ACK from %s", addr)
        return

    # --- 2. Communication helper functions ----------------------------
    def send_to_client(data: bytes):
        """Send data to client using simple segment"""
        seg = Segment(
            src_port=args.port,
            dest_port=syn_seg.src_port,
            payload=data
        )
        GLOBAL_SOCKET.sendto(seg.pack(), addr)
        
    def receive_from_client() -> bytes:
        """Receive data from specific client with timeout"""
        start_time = time.time()
        while time.time() - start_time < 10.0:  # 10 second timeout
            try:
                original_timeout = GLOBAL_SOCKET.gettimeout()
                GLOBAL_SOCKET.settimeout(0.1)
                
                data, recv_addr = GLOBAL_SOCKET.recvfrom(1024)
                GLOBAL_SOCKET.settimeout(original_timeout)
                
                if recv_addr == addr:
                    try:
                        seg = Segment.unpack(data)
                        # Only return payload data (skip handshake packets)
                        if seg.payload and not (seg.flags & (SYN | ACK)):
                            return seg.payload
                    except Exception:
                        continue
                        
            except socket.timeout:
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

    # Create client info with send function
    client_info = {
        "send_func": send_to_client, 
        "name": name, 
        "last_hb": time.time()
    }
    
    with lock:
        clients[addr] = client_info
    broadcast(f"SERVER - {name} has joined!")

    # --- 4. Loop pesan -----------------------------------------------------
    try:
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
                send_to_client("\n".join(history[-20:]).encode())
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
        logging.warning("Error in client loop for %s: %s", addr, str(e))

    # --- 5. Cleanup --------------------------------------------------------
    with lock:
        info = clients.pop(addr, None)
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
#  Accept SYN
# --------------------------------------------------------------------------- #
def accept_connections() -> None:
    """Hanya konsumsi paket SYN.  Paket lain (ACK, data) dibiarkan
    untuk thread klien yg relevan."""
    logging.info("Accept connections thread started")
    while True:
        try:
            # intip tanpa mengonsumsi
            peek_raw, addr = GLOBAL_SOCKET.recvfrom(1024, socket.MSG_PEEK)
            logging.debug(f"Received packet from {addr}")
        except socket.timeout:
            continue

        try:
            seg = Segment.unpack(peek_raw)
        except Exception as e:
            # paket rusak → buang
            logging.warning(f"Invalid packet from {addr}: {e}")
            GLOBAL_SOCKET.recvfrom(1024)
            continue

        # proses hanya jika paket = SYN (bukan SYN+ACK / ACK)
        if seg.flags & SYN and not (seg.flags & ACK):
            # sekarang konsumsi paket itu benar-benar
            raw, addr_real = GLOBAL_SOCKET.recvfrom(1024)
            logging.info(f"Accepting SYN connection from {addr_real}")
            # jalankan thread handler
            threading.Thread(
                target=handle_client, args=(addr_real, seg), daemon=True
            ).start()
        else:
            # bukan SYN → skip (ada thread lain yg handle)
            continue


# --------------------------------------------------------------------------- #
#  Main entry
# --------------------------------------------------------------------------- #
if __name__ == "__main__":
    print(f"[SERVER] Starting chat-room on port {args.port}")
    threading.Thread(target=accept_connections, daemon=True).start()
    threading.Thread(target=heartbeat_monitor, daemon=True).start()
    print(f"[SERVER] Chat-room listening on port {args.port}")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\n[SERVER] Shutting down...")
        GLOBAL_SOCKET.close()
