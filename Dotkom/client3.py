import socket
import threading
import sys
from datetime import datetime
import json
import time
from features.better_udp_socket import BetterUDPSocket

CLIENT_NAME = "ABdul"  
SERVER_ADDR = ('192.168.0.103', 41234)
SRC_PORT = 30000
DEST_PORT = 41234

def clear_last_input_line():
    sys.stdout.write('\x1b[1A')
    sys.stdout.write('\x1b[2K')
    sys.stdout.flush()

def heartbeat_sender(sock):
    while True:
        time.sleep(3)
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
        try:
            msg = sock.receive()
            if msg:
                decoded = msg.decode(errors="ignore").strip()

                try:
                    msg_json = json.loads(decoded)
                    if msg_json.get("type") == "heartbeat":
                        continue 
                except json.JSONDecodeError:
                    pass  

                print(decoded)

        except TimeoutError:
            print("Kena timeout")
            continue
        except Exception as e:
            print("[CLIENT] Listener error:", e)
            break



def main():
    sock = BetterUDPSocket()
    sock.bind(('0.0.0.0', SRC_PORT))
    print("[CLIENT] Starting handshake...")
    while True:
        try:
            initial_seq_num = sock.connect(SERVER_ADDR, SRC_PORT, DEST_PORT)
            print("[CLIENT] Handshake success, seq:", initial_seq_num)
            beat_sender_thread = threading.Thread(target=heartbeat_sender, args=(sock,), daemon=True)
            beat_sender_thread.start()
            break
        except Exception: 
            continue
        except RuntimeError as e:
            print("[CLIENT] Handshake failed:", e)
            continue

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