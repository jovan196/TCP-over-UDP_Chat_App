import socket
import threading
import sys
from datetime import datetime
import json
import time
from features.better_udp_socket import BetterUDPSocket

import argparse

# CLIENT_NAME = "Salawe"  
# SERVER_ADDR = ('127.0.0.1', 42234)
# SRC_PORT = 55000


DEST_PORT = 42234

lock_socket = threading.Lock()

def clear_last_input_line():
    sys.stdout.write('\x1b[1A')
    sys.stdout.write('\x1b[2K')
    sys.stdout.flush()

def heartbeat_sender(sock, CLIENT_NAME):
    while True:
        time.sleep(1)
        formatted_payload = {
            "name": CLIENT_NAME,
            "timestamp": datetime.now().strftime("%I:%M %p"),
            "type": "heartbeat",
            "payload": "<heartbeat>",
        }
        json_payload = json.dumps(formatted_payload)
        try:
            sock.send(json_payload.encode())
        except Exception:
            continue
        except TimeoutError:
            print("kena timeout")
            continue

        
def listen_for_messages(sock):
    while True:
        time.sleep(0.1)
        with lock_socket:
            try:
                msg = sock.receive()
                if msg:
                    decoded = msg.decode(errors="ignore").strip() 
                    print(decoded)

            except TimeoutError:
                print("Kena timeout")
                continue
            except Exception as e:
                print("[CLIENT] Listener error:", e)
                break



def main():
    parser = argparse.ArgumentParser(description="Chat - Client")
    parser.add_argument('server_ip', default='127.0.0.1', help = 'Server IP address')
    parser.add_argument('client_port', type=int, help = 'Client SRC Port')
    parser.add_argument('--name', required=True, help = "Client display name")
    args = parser.parse_args()

    SERVER_ADDR = (args.server_ip, DEST_PORT)
    SRC_PORT = args.client_port
    CLIENT_NAME = args.name
    

    sock = BetterUDPSocket()
    sock.bind(('0.0.0.0', SRC_PORT))
    print("[CLIENT] Starting handshake...")
    try:
        initial_seq_num = sock.connect(SERVER_ADDR, SRC_PORT, DEST_PORT)
        print("[CLIENT] Handshake success, seq:", initial_seq_num)
        beat_sender_thread = threading.Thread(target=heartbeat_sender, args=(sock, CLIENT_NAME), daemon=True)
        beat_sender_thread.start()
    except RuntimeError as e:
        print("[CLIENT] Handshake failed:", e)
        return

    listener_thread = threading.Thread(target=listen_for_messages, args=(sock,), daemon=True)
    listener_thread.start()

    while True:
        try:
            message_text = input()
            clear_last_input_line()
            
            formatted_payload = {
                "name": CLIENT_NAME,
                "timestamp": datetime.now().strftime("%I:%M %p"),
                "payload": message_text
            }
            json_payload = json.dumps(formatted_payload)
            sock.send(json_payload.encode())
            if message_text == "!disconnect":
                break
        except Exception as e:
            print("[CLIENT] Error:", e)
            continue

    sock.close()

if __name__ == '__main__':
    main()

# cth: py Dotkom/client.py 127.0.0.1 58000 --name teonardi
# cth: py Dotkom/client.py 127.0.0.1 55000 --name brigorski
# cth: py Dotkom/client.py 127.0.0.1 56000 --name abdulnegus


