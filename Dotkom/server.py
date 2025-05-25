from features.better_udp_socket import *


import logging

logging.basicConfig(
    level=logging.DEBUG,
    format='[%(asctime)s][%(levelname)s][%(threadName)s] %(message)s',
    datefmt='%H:%M:%S'
)
# ntar mo tambain STATE disini 
# [WAIT_FOR_CONNECTION, CONNECTED, AWAIT_HEARTBEAT, DISCONNECTED, SHUTDOWN]

# todo
#* Server:
#* - 1 Global udp socket
#* - Accept multiple client through handshake, create thread for each clients
#* - Track: connected clients, disconnected clients, last heartbeat


SERVER_PORT = 41234
# DEST_PORT = 12345

GLOBAL_SOCKET = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
GLOBAL_SOCKET.setblocking(True)
GLOBAL_SOCKET.bind(('0.0.0.0', SERVER_PORT))


# key = (ip, port), 
# value = 
# {
# "sock": BetterUDPSocket, 
# "name": str, 
# "last_heartbeat": float
#}

connected_clients = {}

def broadcast(msg, exclude=None):
    for other_addr, entry in connected_clients.items():
        if other_addr == exclude:
            continue
        try:
            entry["sock"].send(msg.encode())
        except:
            pass

def heartbeat_monitor():
    # 30s del client
    while True: 
        now = time.time()
        for addr, entry in list(connected_clients.items()):
            if now - entry["last_heartbeat"] > 30:
                print(f"[SERVER] Timeout, removing {entry['name']}")
                try:
                    print(f"[SERVER] Sending <disconnected> to {addr}")
                    GLOBAL_SOCKET.sendto(b"<disconnected>", addr) #test
                except Exception as e:
                    print(f"[SERVER] Failed to notify {entry['name']} of disconnect: {e}")
                del connected_clients[addr]
        time.sleep(1)

def accept_connections():
    while True:
        data, addr = GLOBAL_SOCKET.recvfrom(128)
        if addr in connected_clients:
            continue
        seg = Segment.unpack(data)
        if seg.flags & SYN: 
            # new client connect
            threading.Thread(target=handle_client, args=(addr, seg), daemon=True).start()


def handle_client(addr, syn_seg):
    # 3-way handshake, register the user, then start their chat loop
    sock = BetterUDPSocket(udp_socket = GLOBAL_SOCKET)

    server_isn = random.randint(0, 2**32 - 1)

    synack_seg = Segment(
        src_port=syn_seg.dest_port,
        dest_port=syn_seg.src_port,
        seq_num=server_isn,
        ack_num=syn_seg.seq_num + 1,
        flags=SYN | ACK
    )

    GLOBAL_SOCKET.sendto(synack_seg.pack(), addr)
    print(f"[SERVER-DEBUG] Sent SYN-ACK to {addr} with server_isn={server_isn}")

    # sock._complete_server_handshake(syn_seg, addr, server_isn)   


    sock.src_port = SERVER_PORT
    sock.dest_port = syn_seg.dest_port
    sock.remote_addr = addr
    sock.connected = True


    connected_clients[addr] = {
        "sock": sock,
        "name": f"User{len(connected_clients) + 1}",
        "last_heartbeat": time.time()
    }

    # bc join
    broadcast(f"SERVER [{time.strftime('%H:%M:%S')}] - {connected_clients[addr]['name']} has joined!")

    threading.Thread(target=client_loop, args=(addr,), daemon=True).start()

def client_loop(addr):
    entry = connected_clients[addr]
    sock = entry["sock"]
    name = entry["name"]

    try:
        while True:
            data = sock.receive()              
            text = data.decode()

            if text == "!disconnect":
                break

            # update heartbeat timestamp
            entry["last_heartbeat"] = time.time()

            # broadcast to everyone
            broadcast(f"{name} [{time.strftime('%H:%M:%S')}]: {text}", exclude=addr)
    except Exception:
        logging.exception(f"Exception in client_loop for {name} ({addr})")
        pass
    finally:
        # clean up on exit
        del connected_clients[addr]
        logging.info(f"{name} disconnected.")



def main():
    server_sock = BetterUDPSocket()
    print(f"[SERVER] Waiting for client on port {SERVER_PORT}…")
    server_sock.listen(SERVER_PORT)
    print("[SERVER] Handshake complete! Entering receive loop…")

    try:
        while True:
            try:
                data = server_sock.receive()
                text = data.decode()
                print(f"[SERVER] Received data: {text!r}")
                server_sock.send(data)
            except socket.timeout:
                continue
            except Exception as e:
                print(f"[SERVER] Receive error: {e}")
                break
    except Exception as f:
        print(f"[SERVER] Error or Client Disconnected: {f}")
    finally:
        server_sock.close()
        print("[SERVER] Connection closed.")

    # # test receive
    # data = sock.receive()
    # print(f"[SERVER] Received data: {data.decode()}")


    # sock.close()

if __name__ == "__main__":
    # main()
    threading.Thread(target=accept_connections, daemon=True).start()
    heartbeat_monitor()