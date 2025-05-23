import socket
from Features.handshake import client_handshake
from Features.flow_control import SlidingWindowSender
from Features.segment import Segment, FIN

SERVER_ADDR = ('127.0.0.1', 41234)
SRC_PORT = 12345
DEST_PORT = 41234

def calculate_next_seq_num(data_length, max_payload_size, seq_start=0):
    num_segments = (data_length + max_payload_size - 1) // max_payload_size
    return seq_start + num_segments

def main():
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    print("[CLIENT] Starting handshake...")
    handshake_success, initial_seq_num = client_handshake(sock, SERVER_ADDR, SRC_PORT, DEST_PORT)
    if handshake_success:
        print("[CLIENT] Handshake successful!")
    else:
        print("[CLIENT] Handshake failed.")
        sock.close()
        return

    seq_start = initial_seq_num + 1
    data = b'hello hello hello hello hello hello hello hhello hello hello hello hello hello hello'
    # Use SlidingWindowSender to send data with sliding window
    data_seg = Segment(SRC_PORT, DEST_PORT, seq_num=seq_start, payload=data)
    sock.sendto(data_seg.pack(), SERVER_ADDR)
    # sender = SlidingWindowSender(sock, SERVER_ADDR)
    # sender.send_data(data, SRC_PORT, DEST_PORT, seq_start=seq_start)

    # Send FIN segment
    fin_seq_num = seq_start + len(data)
    fin_seg = Segment(SRC_PORT, DEST_PORT, seq_num=fin_seq_num, flags=FIN)
    print(f"[CLIENT] Sending FIN segment seq={fin_seq_num}")
    sock.sendto(fin_seg.pack(), SERVER_ADDR)

    print("[CLIENT] Data and FIN sent. Closing socket.")
    sock.close()

if __name__ == "__main__":
    main()