from features.better_udp_socket import *

SERVER_ADDR = ('127.0.0.1', 41234)
SRC_PORT = 12345
DEST_PORT = 41234

def main():
    sock = BetterUDPSocket()
    print("[CLIENT] Starting handshake...")
    try:
        initial_seq_num = sock.connect(SERVER_ADDR, SRC_PORT, DEST_PORT)
    except RuntimeError as e:
        sock.close()
        return

    data = b'Tung tUng tuNg tunG SaHoor!!'
    sock.send(data) 
    sock.close()

if __name__ == "__main__":
    main()