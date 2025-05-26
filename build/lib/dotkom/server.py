from features.better_udp_socket import *

# ntar mo tambain STATE disini 
# [WAIT_FOR_CONNECTION, CONNECTED, AWAIT_HEARTBEAT, DISCONNECTED, SHUTDOWN]

SRC_PORT = 41234
DEST_PORT = 12345

def main():
    sock = BetterUDPSocket()
    try:
        sock.listen(SRC_PORT)
    except RuntimeError as e:
        sock.close()
        return

    data = sock.receive()
    print(f"[SERVER] Received data: {data.decode()}")
    sock.close()

if __name__ == "__main__":
    main()