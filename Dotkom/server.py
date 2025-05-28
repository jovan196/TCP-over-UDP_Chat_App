import threading
import socket
from datetime import datetime
from features.better_udp_socket import BetterUDPSocket
from features.segment import Segment, SYN
import queue
import time

SRC_PORT = 41234

clients = []

def main(): 
    main_sock = BetterUDPSocket()
    main_sock.bind(('10.97.56.32', SRC_PORT))
    print(f"[SERVER] Listening on port {SRC_PORT}...")
    result_queue = queue.Queue()

    while True:
        try:
            data, client_addr = main_sock.socket.recvfrom(128)
            syn_seg = Segment.unpack(data)

            if syn_seg.flags & SYN:
                # Spawn a thread to handle this client's handshake
                client_thread = threading.Thread(
                    target=main_sock.listen, 
                    args=(main_sock.socket, SRC_PORT, client_addr, syn_seg, result_queue)
                )
                client_thread.daemon = True
                client_thread.start()
                client_isn = result_queue.get() 

                client_info = {
                    'ip': main_sock.remote_addr[0],
                    'port': main_sock.remote_addr[1],
                    'client_isn': client_isn,
                    'dest_port': main_sock.dest_port,
                    'time_out': 5 # sementara 5
                }
                print(client_isn)
                clients.append(client_info)
                print("Client Info List:")
                for info in clients:
                    print(info)

        except TimeoutError:
            print("timeout error")
            continue
        except Exception as e:
            if isinstance(e, socket.error) and e.errno == 10054:
                print(f"[SERVER] Ignored socket error (10054): {e}")
                continue
            else:
                print(f"[SERVER] Socket error: {e}")
            continue

if __name__ == "__main__":
    main()