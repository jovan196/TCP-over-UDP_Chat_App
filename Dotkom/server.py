import socket
from Features.handshake import server_handshake
from Features.flow_control import SlidingWindowReceiver

LISTEN_ADDR = ('0.0.0.0', 41234)
SRC_PORT = 41234
DEST_PORT = 12345

def main():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sock.bind(LISTEN_ADDR)
    print("[SERVER] Waiting for handshake...")
    success, client_addr, client_isn = server_handshake(sock)
    if success:
        print(f"[SERVER] Handshake successful with {client_addr}!")
    else:
        print("[SERVER] Handshake failed.")
        sock.close()
        return

    print("[SERVER] Receiving data...")
    receiver = SlidingWindowReceiver(sock, expected_seq=client_isn + 1)
    data = receiver.receive_data(SRC_PORT, DEST_PORT)
    print(f"[SERVER] Received data: {data!r}")
    print("[SERVER] Closing socket.")
    sock.close()

if __name__ == "__main__":
    main()