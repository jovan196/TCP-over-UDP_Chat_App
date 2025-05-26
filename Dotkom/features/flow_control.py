import threading
import time
from features.segment import Segment, ACK, FIN, MAX_PAYLOAD_SIZE

class GoBackNSender:
    def __init__(self, sock, dest_addr, window_size=4, timeout=0):
        self.sock = sock
        self.dest_addr = dest_addr
        self.window_size = window_size
        self.timeout = timeout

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
                    ack_data, _ = self.sock.recvfrom(128)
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

        ack_thread.join(timeout=0.1)

        # --- Four-way handshake start ---
        fin_seq = segments[-1].seq_num + len(segments[-1].payload) if segments else seq_start
        fin_seg = Segment(src_port, dest_port, seq_num=fin_seq, flags=FIN)

        max_retries = 3
        timeout = 2

        # 1. Send FIN and wait for ACK
        ack_received = False
        for attempt in range(max_retries):
            self.sock.sendto(fin_seg.pack(), self.dest_addr)
            try:
                self.sock.settimeout(0)
                data, _ = self.sock.recvfrom(128)
                seg = Segment.unpack(data)
                if (seg.flags & ACK) and seg.ack_num == fin_seq + 1:
                    ack_received = True
                    break
            except Exception:
                pass

        # 2. Wait for FIN from receiver
        fin_received = False
        for attempt in range(max_retries):
            try:
                self.sock.settimeout(timeout)
                data, _ = self.sock.recvfrom(128)
                seg = Segment.unpack(data)
                if seg.flags & FIN:
                    ack_seg = Segment(src_port, dest_port, ack_num=seg.seq_num + 1, flags=ACK)
                    self.sock.sendto(ack_seg.pack(), self.dest_addr)
                    print(f"[GoBackNSender] Received FIN, sent final ACK (ack_num={seg.seq_num + 1})")
                    fin_received = True
                    break
            except Exception:
                print(f"[GoBackNSender] No FIN received on attempt {attempt + 1}")

        # if not fin_received:
        #     print("[GoBackNSender] No FIN received from receiver, closing anyway.")

        self.sock.settimeout(None)


class GoBackNReceiver:
    def __init__(self, sock):
        self.sock = sock

    def receive_data(self, src_port, dest_port, expected_seq=0, timeout=5):
        received_data = []
        Rn = expected_seq
        sender_addr = None
        fin_received = False
        self.sock.settimeout(timeout)
        # print(f"[Receiver] Starting receive loop, expecting seq={Rn}")

        # --- 1. Receive all data segments ---
        try:
            while True:
                try:
                    data, addr = self.sock.recvfrom(128)
                except Exception:
                    print("[Receiver] Timeout reached, ending receive loop.")
                    break

                seg = Segment.unpack(data)
                sender_addr = addr
                # print(f"[Receiver] Received segment: seq={seg.seq_num}, flags={seg.flags}")

                if seg.flags & FIN:
                    print(f"[Receiver] Received FIN from sender (seq={seg.seq_num})")
                    fin_ack = Segment(src_port, dest_port, ack_num=seg.seq_num + 1, flags=ACK)
                    self.sock.sendto(fin_ack.pack(), sender_addr)
                    print(f"[Receiver] Sent ACK for FIN (ack_num={seg.seq_num + 1})")
                    fin_received = True
                    break

                if seg.seq_num == Rn and seg.verify_checksum():
                    received_data.append(seg.payload)
                    Rn += len(seg.payload)

                ack_seg = Segment(src_port, dest_port, ack_num=Rn, flags=ACK)
                self.sock.sendto(ack_seg.pack(), sender_addr)
                print(f"[Receiver] Sent ACK (ack_num={Rn})")

        except Exception as e:
            print(f"[Receiver] Exception during data reception: {e}")

        if not sender_addr:
            print("[Receiver] No sender address, exiting.")
            return b''.join(received_data)

        # --- 2. If FIN was not received during data phase, wait for it ---
        if not fin_received:
            for attempt in range(3):
                try:
                    self.sock.settimeout(0)
                    data, _ = self.sock.recvfrom(128)
                    seg = Segment.unpack(data)
                    if seg.flags & FIN:
                        fin_ack = Segment(src_port, dest_port, ack_num=seg.seq_num + 1, flags=ACK)
                        self.sock.sendto(fin_ack.pack(), sender_addr)
                        break
                except:
                    pass

        # --- 3. Send our own FIN, wait for final ACK ---
        fin_seg = Segment(src_port, dest_port, seq_num=0, flags=FIN)
        max_retries = 3
        final_ack_received = False

        for attempt in range(max_retries):
            self.sock.sendto(fin_seg.pack(), sender_addr)
            try:
                self.sock.settimeout(0)
                data, _ = self.sock.recvfrom(128)
                seg = Segment.unpack(data)
                if (seg.flags & ACK) and seg.ack_num == 1:
                    final_ack_received = True
                    break
            except:
                pass


        self.sock.settimeout(None)
        return b''.join(received_data)
