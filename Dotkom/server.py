import threading
import socket
from datetime import datetime
from features.better_udp_socket import BetterUDPSocket
from features.segment import Segment, SYN, ACK, FIN
import queue
import json
import time

SRC_PORT = 41234

clients = []

def heartbeat_check():
    while True:
        current_time = time.time()
        for client in clients[:]: 
            try:
                if current_time - client['last_heartbeat'] > client['time_out']:
                    print(f"[SERVER] No heartbeat from {(client['ip'], client['port'])}, removing client.")
                    clients.remove(client)
                    continue

                hb_sock = BetterUDPSocket()
                hb_sock.remote_addr = (client['ip'], client['port'])
                hb_sock.src_port = SRC_PORT
                hb_sock.dest_port = client['port']

                heartbeat_msg = json.dumps({"type": "heartbeat"}).encode()
                hb_sock.send(heartbeat_msg)
            except Exception as e:
                print(f"[SERVER] Heartbeat error: {e}")
        time.sleep(3)



def broadcast_message(name, message):
    timestamp = datetime.now().strftime("%I:%M %p")
    formatted_message = f"{name} [{timestamp}]: {message}"

    for client in clients:
        try:
            temp_sock = BetterUDPSocket()
            temp_sock.remote_addr = (client['ip'], client['port'])
            temp_sock.src_port = SRC_PORT
            temp_sock.dest_port = client['port']

            print(f"sending reliably to {(client['ip'], client['port'])}")
            temp_sock.send(formatted_message.encode())
            print("send successful")
        except Exception as e:
            print(f"[SERVER] Error sending to {(client['ip'], client['port'])}: {e}")



def handle_receive(sock_obj, client_addr):
    try:
        global clients
        data = sock_obj.receive()
        if data:
            decoded = data.decode(errors='ignore')
            msg_json = json.loads(decoded)
            name = msg_json.get("name", "unknown")
            timestamp = msg_json.get("timestamp", "unknown time")
            payload = msg_json.get("payload", "")

            print(f"{timestamp} | {name} ({client_addr[0]}:{client_addr[1]}) : {payload}")

            if payload == "<heartbeat_ack>":
                for c in clients:
                    if (c['ip'], c['port']) == client_addr:
                        c['last_heartbeat'] = time.time()
                        print(f"[SERVER] Heartbeat ACK received from {client_addr}")
                        return

            if payload == "!disconnect":
                clients = [c for c in clients if (c['ip'], c['port']) != client_addr]
                print(f"[SERVER] Client {client_addr} disconnected and removed from list.")
            else:
                broadcast_message(name, payload)

    except Exception as e:
        print(f"[SERVER] Receive error from {client_addr}: {e}")



def main(): 
    main_sock = BetterUDPSocket()
    main_sock.bind(('192.168.0.103', SRC_PORT))
    print(f"[SERVER] Listening on port {SRC_PORT}...")
    result_queue = queue.Queue()

    while True:
        try:
            data, client_addr = main_sock.socket.recvfrom(128)
            seg = Segment.unpack(data)

            if (seg.flags & ACK) or (seg.flags & FIN): # flag avoid spam 4 handshake
                continue

            if seg.flags & SYN:

                # Avoid duplicate handshake from same client
                if client_addr in [(c['ip'], c['port']) for c in clients]:
                    continue


                # Spawn a thread to handle this client's handshake
                client_thread = threading.Thread(
                    target=main_sock.listen, 
                    args=(main_sock.socket, SRC_PORT, client_addr, seg, result_queue)
                )
                client_thread.daemon = True
                client_thread.start()
                client_thread.join()

                client_isn = result_queue.get() 
                client_info = {
                    'ip': main_sock.remote_addr[0],
                    'port': main_sock.remote_addr[1],
                    'client_isn': client_isn,
                    'dest_port': main_sock.dest_port,
                    'time_out': 5 # sementara 5
                }
                clients.append(client_info)
                print("Client Info List:")
                for info in clients:
                    print(info)

            elif seg.flags == 0:
                if client_addr not in [(c['ip'],c['port']) for c in clients]:
                    print(f"[SERVER] Unknown sender, starting receive thread: {client_addr}")

                recv_thread = threading.Thread(target=handle_receive, args=(main_sock,client_addr), daemon=True)
                recv_thread.start()

        except Exception as e:
            print(e)
        except TimeoutError:
            pass
            continue

if __name__ == "__main__":
    main()