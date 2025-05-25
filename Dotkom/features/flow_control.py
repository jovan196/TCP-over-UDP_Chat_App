import threading
import time
from features.segment import Segment, ACK, FIN, MAX_PAYLOAD_SIZE

class GoBackNSender:
    def __init__(self, sock, remote_addr, window_size=4, timeout=1.0):
        self.sock = sock
        self.dest_addr = remote_addr
        self.window_size = window_size
        self.timeout = timeout

    # ============================== SEND DATA ===============================
    def send_data(self, data, src_port, dest_port, seq_start=0):
        # Split data into segments
        chunks = [data[i:i+MAX_PAYLOAD_SIZE] for i in range(0, len(data), MAX_PAYLOAD_SIZE)]
        seq_nums = [seq_start + sum(len(c) for c in chunks[:i]) for i in range(len(chunks))]
        segments = [Segment(src_port, dest_port, seq_num=seq, payload=chunk) for seq, chunk in zip(seq_nums, chunks)]
        total = len(segments)
        base = 0
        next_seq = 0
        acked = [False] * total

        def start_timer():
            return time.time()

        def timer_expired(start):
            return time.time() - start > self.timeout

        # ACK listener thread
        def ack_listener():
            nonlocal base
            while base < total:
                try:
                    ack_data, addr = self.sock.recvfrom(128)

                    # Check ACK from correct receiver
                    if addr != self.dest_addr:
                        continue
                    
                    ack_seg = Segment.unpack(ack_data)
                    if ack_seg.flags & ACK:
                        ack_num = ack_seg.ack_num
                        for i, seg in enumerate(segments):
                            seg_end = seg.seq_num + len(seg.payload)
                            if seg_end <= ack_num:
                                acked[i] = True
                        while base < total and acked[base]:
                            base += 1
                except Exception:
                    continue

        ack_thread = threading.Thread(target=ack_listener, daemon=True)
        ack_thread.start()

        timer_start = None

        while base < total:
            while next_seq < base + self.window_size and next_seq < total:
                self.sock.sendto(segments[next_seq].pack(), self.dest_addr)
                if base == next_seq:
                    timer_start = start_timer()
                next_seq += 1

            time.sleep(0.01)
            if timer_start and timer_expired(timer_start):
                for i in range(base, min(base + self.window_size, total)):
                    self.sock.sendto(segments[i].pack(), self.dest_addr)
                timer_start = start_timer()

        ack_thread.join()

    
        # --- Four-way handshake start --- COMMENTED TEMP FOR DEV
        # 1. Send FIN
        # fin_seq = segments[-1].seq_num + len(segments[-1].payload) if segments else seq_start
        # fin_seg = Segment(src_port, dest_port, seq_num=fin_seq, flags=FIN)

        # self.sock.sendto(fin_seg.pack(), self.dest_addr)

        # # 2. Wait for ACK (for FIN)
        # while True:
        #     data, _ = self.sock.recvfrom(128)
        #     seg = Segment.unpack(data)
        #     if (seg.flags & ACK) and seg.ack_num == fin_seq + 1:
        #         break

        # # 3. Wait for FIN from receiver
        # while True:
        #     data, _ = self.sock.recvfrom(128)
        #     seg = Segment.unpack(data)
        #     if seg.flags & FIN:
        #         # 4. Send ACK for receiver's FIN
        #         ack_seg = Segment(src_port, dest_port, ack_num=seg.seq_num + 1, flags=ACK)
        #         self.sock.sendto(ack_seg.pack(), self.dest_addr)
        #         break

class GoBackNReceiver:
    def __init__(self, sock, remote_addr):
        self.sock = sock
        self.remote_addr = remote_addr

    # ============================== RECEIVE DATA ===============================
    def receive_data(self, src_port, dest_port, expected_seq=0):
        received_data = []
        Rn = expected_seq
        sender_addr = None
        fin_seq = None
        fin_seq_received = None

        # add timeout for main receive loop
        self.sock.settimeout(3.0)

        while True:
            try:
                data, addr = self.sock.recvfrom(128)
            except self.sock.timeout:
                continue
            except Exception as e:
                print(f"[GoBackNReceiver] Error in main loop: {e}")
                raise

            if addr != self.remote_addr:
                continue

            seg = Segment.unpack(data)

            sender_addr = addr
            if seg.flags & FIN:
                # 1. Send ACK for FIN
                fin_seq = seg.seq_num
                ack_seg = Segment(src_port, dest_port, ack_num=fin_seq + 1, flags=ACK)
                self.sock.sendto(ack_seg.pack(), addr)
                break
            if seg.seq_num == Rn and seg.verify_checksum():
                received_data.append(seg.payload)
                Rn += len(seg.payload)
            ack_seg = Segment(src_port, dest_port, ack_num=Rn, flags=ACK)
            self.sock.sendto(ack_seg.pack(), addr)

        # 2. When ready to close, send FIN
        fin_seg = Segment(src_port, dest_port, seq_num=Rn, flags=FIN)
        self.sock.sendto(fin_seg.pack(), sender_addr)

        # 3. Wait for ACK for our FIN
        while True:
            try:
                data, addr = self.sock.recvfrom(128)

                if addr != self.remote_addr:
                    continue

                seg = Segment.unpack(data)
                if (seg.flags & ACK) and (seg.ack_num == Rn + 1):
                    print(f"[GoBackNReceiver] Received final ACK for our FIN from {addr}.")
                    break
            except self.sock.timeout:
                print(f"[GoBackNReceiver] Timeout waiting for ACK for our FIN from {self.remote_addr}. Retrying FIN...")
                self.sock.sendto(fin_seg.pack(), self.remote_addr) # Resend FIN
            except Exception as e:
                print(f"[GoBackNReceiver] Error waiting for final ACK: {e}")
                break # Break on other errors

        return b''.join(received_data)