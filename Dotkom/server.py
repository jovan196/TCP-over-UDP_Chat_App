import threading
import socket
from datetime import datetime
from features.better_udp_socket import BetterUDPSocket
from features.segment import Segment, SYN, ACK, FIN, RECV_BUFFER
import queue
import json
import time
import os

SRC_PORT = 42234
TIMEOUT = 5

SERVER_PASSWORD = "ambatheo"

clients = []
client_lock = threading.Lock()

def heartbeat_manager(client):
    global clients
    while True:
        time.sleep(1)
        client['time_out'] -= 1
        if client['time_out'] <= 0:
            print(f"[SERVER] Client {(client['ip'], client['port'])} timed out, removing.")
            if client in clients:
                clients.remove(client)
                print("found deletion")
                queue_payload_adder("SERVER", f"Client {client['ip']} timed out and has been removed.")
            break

def queue_payload_adder(name, payload):
    global clients
    timestamp = datetime.now().strftime("%I:%M %p")
    formatted_message = {
        "name": name,
        "timestamp": timestamp,
        "type": "message",
        "payload": payload
    }
    json_message = json.dumps(formatted_message)

    print("Queueing")
    for client in clients:
        if (client['ip'], client['port']):
            client['queue'].put(json_message)
            print("Queue succeed")


def send_queued_messages(client):
    while not client['queue'].empty():
        try:
            msg = client['queue'].get()
            temp_sock = BetterUDPSocket()
            temp_sock.remote_addr = (client['ip'], client['port'])
            temp_sock.src_port = SRC_PORT
            temp_sock.dest_port = client['port']
            print(f"[SERVER] Sending queued message to {(client['ip'], client['port'])}")
            temp_sock.send(msg.encode())
        except Exception as e:
            print(f"[SERVER] Error sending to {(client['ip'], client['port'])}: {e}")

def handle_receive(sock_obj, client_addr):
    global TIMEOUT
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

            if payload == "<heartbeat>":
                for c in clients:
                    if (c['ip'], c['port']) == client_addr:
                        c['time_out'] = TIMEOUT
                        print(f"[SERVER] Heartbeat ACK received from {client_addr}")
                        send_queued_messages(c)
                        return

            if payload.startswith("!kill"):
                # queue_payload_adder(f"SERVER", msg_json.get("password", ""))
                if msg_json.get("password", "") == SERVER_PASSWORD:
                    queue_payload_adder(f"SERVER", "[SERVER] Received kill command from {name}, shutting down SERVER...")
                    queue_payload_adder("SERVER", "KILLNOW")
                    time.sleep(1)

                    for client in clients:
                        try:
                            temp_sock = BetterUDPSocket()
                            temp_sock.remote_addr = (client['ip'], client['port'])
                            temp_sock.src_port = SRC_PORT
                            temp_sock.dest_port = client['port']
                            temp_sock.close()
                        except Exception as e:
                            print(f"[SERVER] Error sending to {(client['ip'], client['port'])}: {e}")
                    try:
                        sock_obj.close()
                    except Exception:
                        pass
                    os._exit(0)
                else:
                    print(f"[SERVER] Invalid kill password attempt by {name}.")
                    queue_payload_adder("SERVER", f"[SERVER] {name} attempted to use !kill with an invalid password.")
                
            elif payload == "!disconnect":
                for c in clients:
                    if (c['ip'], c['port']) == client_addr:
                        c['time_out'] = TIMEOUT
                        print(f"[SERVER] Heartbeat ACK received from {client_addr}")
                        send_queued_messages(c)
                        return
                print(f"[SERVER] Client {client_addr} disconnected and removed from list.")
                # queue_payload_adder("SERVER", f"Client {client_addr} has been disconnected.")
            else:
                if payload.startswith("!"):
                    queue_payload_adder("SERVER", f"[SERVER] Invalid command!")
                else:
                    queue_payload_adder(name, payload)

                


    except Exception as e:
        print(f"[SERVER] Receive error from {client_addr}: {e}")

SKUY = 0

def main(): 
    global SKUY
    global TIMEOUT
    main_sock = BetterUDPSocket()
    main_sock.bind(('127.0.0.1', SRC_PORT))
    print(f"[SERVER] Listening on port {SRC_PORT}...")
    result_queue = queue.Queue()

    while True:
        try:
            data, client_addr = main_sock.socket.recvfrom(RECV_BUFFER)
            seg = Segment.unpack(data)

            if (seg.flags & ACK) or (seg.flags & FIN):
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
                    'time_out': TIMEOUT,
                    'sending_payload': False,
                    'queue': queue.Queue()
                }

                clients.append(client_info)
                print("Client Info List:")
                for info in clients:
                    print(info)
                threading.Thread(target=heartbeat_manager, args=(client_info,), daemon=True).start()

            elif seg.flags == 0:
                if client_addr not in [(c['ip'],c['port']) for c in clients]:
                    print(f"[SERVER] Unknown sender, starting receive thread: {client_addr}")
                    continue
                
                SKUY += 1
                print(f"skuy : {SKUY} || IP ADDRESS: {client_addr}")
                for client in clients:
                    if client['ip'] == client_addr[0] and client['port'] == client_addr[1]:
                        if client['sending_payload'] == False:
                            client['sending_payload'] = True
                            t_receive = threading.Thread(target=handle_receive, args=(main_sock, client_addr), daemon=True)
                            t_receive.start()
                            t_receive.join()
                            client['sending_payload'] = False
                        else: 
                            continue
                            

        except Exception as e:
            print(e)
        except TimeoutError:
            pass
            continue

if __name__ == "__main__":
    main()