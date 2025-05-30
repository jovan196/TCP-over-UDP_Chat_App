import socket
import threading
import sys, os
from datetime import datetime
import json
import time
from features.better_udp_socket import BetterUDPSocket
import argparse

# GLOBAL VARIABLES
DEST_PORT = 42234
lock_socket = threading.Lock()

# UI purpose
def clear_last_input_line():
    sys.stdout.write('\x1b[1A')
    sys.stdout.write('\x1b[2K')
    sys.stdout.flush()

# Json payload formatted
def create_json_payload(name, msg_type, payload):
    message = {
        "name": name,
        "type": msg_type,
        "payload": payload,
    }
    return json.dumps(message)

# Heartbeat thread sender
def heartbeat_sender(sock, CLIENT_NAME):
    while True:
        time.sleep(1)
        formatted_payload = create_json_payload(CLIENT_NAME, "heartbeat", "")
        try:
            sock.send(formatted_payload.encode())
        except Exception:
            print("Exception, heartbeat_sender client.py")
            continue
        except TimeoutError:
            print("Time out, heartbeat_sender client.py")
            continue

# Listen for incoming message from server (thread)
def listen_for_messages(sock):
    while True:
        time.sleep(0.1)
        with lock_socket:
            try:
                msg = sock.receive()
                decoded = msg.decode(errors="ignore").strip()
                if not decoded:
                    continue
            
                # Decode json
                msg_json = json.loads(decoded)
                name = msg_json.get("name")
                msg_type = msg_json.get("type")
                timestamp = msg_json.get("timestamp")
                payload = msg_json.get("payload")
                formatted_message = f"{name} [{timestamp}]: {payload}"

                # Server force disconnect client
                if msg_type == "terminate_connection":
                    print("[CLIENT] Server dead , BABAY!")
                    sock.close()
                    os._exit(0)

                # Server kick client because AFK :(
                if msg_type == "terminate_afk":
                    print("[CLIENT] YOU AFK too long lAA!!")
                    sock.close()
                    os._exit(0)

                # Message from server
                else:
                    print(formatted_message)

            except TimeoutError:
                print("Timeout, Listen_for_message client.py ")
                continue
            except Exception:
                print("Exception, Listen_for_message client.py")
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

    # Handshake -> connection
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

    # Listen incomming messages from server
    listener_thread = threading.Thread(target=listen_for_messages, args=(sock,), daemon=True)
    listener_thread.start()

    while True:
        try:
            # Input paylaod
            message_text = input()
            clear_last_input_line()

            if not message_text.strip():
                continue

            # Client disconnect manually
            if (message_text == "!disconnect"):
                json_payload = create_json_payload(CLIENT_NAME, "disconnect", "")
                sock.send(json_payload.encode())
                break

            # Client kill server / change name
            parts = message_text.strip().split(' ', 1)
            if len(parts) == 2:
                first_part, second_part = parts
            else:
                first_part = parts[0]
                second_part = ""

            # Client changing name
            if (first_part == "!change"):
                if len(parts) > 1:
                    new_name = second_part
                    print(f"[CLIENT] Changed name to {new_name}!")
                    CLIENT_NAME = new_name
                else:
                    print("No name provided!")
                continue

            # Client kills server
            if (first_part == '!kill'):
                if (len(parts) < 2):
                    print("[CLIENT] Usage: !kill <password>!")
                    continue
                password = second_part
                formatted_json_payload = create_json_payload(CLIENT_NAME, "change_password", password)

            # Client send normmal message
            formatted_json_payload = create_json_payload(CLIENT_NAME, "message", message_text)
            sock.send(formatted_json_payload.encode())

        except Exception as e:
            print("[CLIENT] Error:", e)
            continue

    sock.close()

if __name__ == '__main__':
    main()

# cth: python Dotkom/client.py 127.0.0.1 58600 --name teonardi
# cth: python Dotkom/client.py 127.0.0.1 55090 --name brigorski
# cth: python Dotkom/client.py 127.0.0.1 56060 --name abdulnegus


