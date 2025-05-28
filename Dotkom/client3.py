import socket  # Added import for socket module
import threading
import sys
from datetime import datetime
import json
from features.better_udp_socket import BetterUDPSocket

CLIENT_NAME = "Salawe"  
SERVER_ADDR = ('10.97.56.32', 41234)
SRC_PORT = 55000
DEST_PORT = 41234

def clear_last_input_line():
    # Move cursor up and clear the line
    sys.stdout.write('\x1b[1A')  # Move cursor up one line
    sys.stdout.write('\x1b[2K')  # Clear the entire line
    sys.stdout.flush()

def listen_for_messages(sock):
    # Set an appropriate timeout (in seconds) for the underlying socket.
    sock.socket.settimeout(1)  # 1 second timeout
    while True:
        try:
            # Attempt to receive a message (will block up to 1 second)
            msg = sock.receive()
            if msg:
                decoded = msg.decode(errors="ignore")
                if decoded.strip():
                    print(decoded)
        except TimeoutError:
            # No data within timeout period; continue listening.
            continue
        except Exception as e:
            print("[CLIENT] Listener error:", e)
            break

def main():
    sock = BetterUDPSocket()
    sock.bind(('0.0.0.0', SRC_PORT))
    print("[CLIENT] Starting handshake...")
    try:
        initial_seq_num = sock.connect(SERVER_ADDR, SRC_PORT, DEST_PORT)
        print("[CLIENT] Handshake success, seq:", initial_seq_num)
    except RuntimeError as e:
        print("[CLIENT] Handshake failed:", e)
        return

    listener_thread = threading.Thread(target=listen_for_messages, args=(sock,), daemon=True)
    listener_thread.start()

    while True:
        try:
            message_text = input()
            clear_last_input_line()
            
            # Create a structured payload as a JSON object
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
            break

    sock.close()

if __name__ == '__main__':
    main()