import socket  # Added import for socket module
import threading
from features.better_udp_socket import BetterUDPSocket

SERVER_ADDR = ('127.0.0.1', 41234)
SRC_PORT = 12345
DEST_PORT = 41234

def listen_for_messages(sock):
    while True:
        try:
            # Call receive() to get broadcast messages from the server
            msg = sock.receive()
            print("[CLIENT] Received broadcast:", msg.decode())
        except Exception as e:
            print("[CLIENT] Listener error:", e)
            break

def main():
    sock = BetterUDPSocket()
    print("[CLIENT] Starting handshake...")
    try:
        # Pass the required arguments to connect()
        initial_seq_num = sock.connect(SERVER_ADDR, SRC_PORT, DEST_PORT)
        print("[CLIENT] Handshake success, seq:", initial_seq_num)
    except RuntimeError as e:
        print("[CLIENT] Handshake failed:", e)
        sock.close()
        return

    # Set socket timeout (e.g., 2 seconds) for sending operations.
    sock.socket.settimeout(2)

    # Start listener thread to handle incoming broadcast messages.
    listener_thread = threading.Thread(target=listen_for_messages, args=(sock,), daemon=True)
    listener_thread.start()

    while True:
        try:
            data = input()
            sock.send(data.encode())
            print("[CLIENT] Data sent")
        except socket.timeout:
            print("[CLIENT] Timeout occurred, please try again.")
        except Exception as e:
            print(f"[CLIENT] Error: {e}")
            break

    sock.close()

if __name__ == '__main__':
    main()