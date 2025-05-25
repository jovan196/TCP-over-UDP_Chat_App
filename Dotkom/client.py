from features.better_udp_socket import *

SERVER_ADDR = ('127.0.0.1', 41234)
SRC_PORT = 12345
DEST_PORT = 41234

def send_heartbeat():
    while True:
        try:
            sock.send(b"<heartbeat>")
            time.sleep(1)
        except Exception:
            break
    

def receive_loop():
    while True:
        try:
            data = sock.receive()
            text = data.decode()
            print(f"[CLIENT] Received data: {text}")
            if text == "<disconnected>":
                print("[CLIENT] Disconnected from server (timeout).")
                break
        except Exception as e:
            print(f"[CLIENT] Receive error: {e}")
            break

def user_input():
    while True:
        line = input()
        try:
            sock.send(line.encode())
        except Exception:
            break
        if line == "!disconnect":
            break


def main():
    global sock
    sock = BetterUDPSocket()

    print("[CLIENT] Starting handshake...")
    try:
        sock.connect(SERVER_ADDR, SRC_PORT, DEST_PORT)
    except RuntimeError as e:
        print("[CLIENT] Handshake failed.")
        sock.close()
        return

    print("[CLIENT] Handshake successful!")

    #1) Heartbeat thread
    threading.Thread(target=send_heartbeat, daemon=True).start()
    #2) Receive thread
    threading.Thread(target=receive_loop, daemon=True).start()
    #3) User input thread
    user_input()


    # TEST
    # data = b'MEONG'
    # sock.send(data) 

    sock.close()

if __name__ == "__main__":
    main()