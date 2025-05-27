import socket  # Added import for socket module
import threading
import sys
import json
from datetime import datetime
from features.better_udp_socket import BetterUDPSocket
import argparse

# CLIENT_NAME = "TeoNIGGG"  
# SERVER_ADDR = ('127.0.0.1', 42234)
# SRC_PORT = 59000
DEST_PORT = 42234

def clear_last_input_line():
    # Move cursor up and clear the line
    sys.stdout.write('\x1b[1A')  # Move cursor up one line
    sys.stdout.write('\x1b[2K')  # Clear the entire line
    sys.stdout.flush()

def listen_for_messages(sock):
    while True:
        try:
            # Call receive() to get broadcast messages from the server
            msg = sock.receive()
            decoded = msg.decode()
            if len(decoded) > 1:
                print(decoded)
        except Exception as e:
            print("[CLIENT] Listener error:", e)
            break

def handle_command(message, sock, client_name):
    message = message.strip().split(" ", 1)
    command = message[0]

    if command == "!disconnect":
        print("[CLIENT] Disconnecting...")
        disconnect_notice = {
            "name": client_name,
            "timestamp": datetime.now().strftime("%I:%M %p"),
            "command": "disconnect"
        }
        try:
            sock.send(json.dumps(disconnect_notice).encode())
        except Exception as e:
            print(f"[CLIENT] Error sending disconnect notice: {e}")
        sys.exit(0)
    elif command == "!kill":
        if len(message) < 2:
            print("[CLIENT] Usage: !kill <password>")
            return client_name
        password = message[1]
        kill_payload = {
            "name": client_name,
            "timestamp": datetime.now().strftime("%I:%M %p"),
            "command": "kill",
            "password": password
        }
        try:
            sock.send(json.dumps(kill_payload).encode())
        except Exception as e:
            print(f"[CLIENT] Error sending kill command: {e}")
        return client_name
    elif command == "!change": 
        if (len(message) < 2):
            print("[CLIENT] Usage: !change <new_name>")
            return client_name
        new_name = message[1]
        print(f"[CLIENT] Changed name to {new_name}")
        return new_name

def main():
    # ================= PARSER ARGS =================
    parser = argparse.ArgumentParser(description="Chat Client")
    parser.add_argument('server_ip', default='127.0.0.1', help='Server IP address (default: localhost)')
    parser.add_argument("client_port", type=int, help="Client source port")
    parser.add_argument("--name", required=True, help = "Client display name")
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
    except RuntimeError as e:
        print("[CLIENT] Handshake failed:", e)
        return

    listener_thread = threading.Thread(target=listen_for_messages, args=(sock,), daemon=True)
    listener_thread.start()

    while True:
        try:
            message_text = input()
            clear_last_input_line()

            if message_text.startswith("!disconnect") or message_text.startswith("!kill") or message_text.startswith("!change"):
                CLIENT_NAME = handle_command(message_text, sock, CLIENT_NAME)
                continue

            if not message_text.strip():
                continue

            # Create a structured payload as a JSON object
            formatted_payload = {
                "name": CLIENT_NAME,
                "timestamp": datetime.now().strftime("%I:%M %p"),
                "payload": message_text
            }
            json_payload = json.dumps(formatted_payload)
            sock.send(json_payload.encode())
        except Exception as e:
            print("[CLIENT] Error:", e)
            break

    sock.close()

if __name__ == '__main__':
    main()
    # cth: py Dotkom/client.py 127.0.0.1 58000 --name teonardi
    # cth: py Dotkom/client.py 127.0.0.1 55000 --name brigorski