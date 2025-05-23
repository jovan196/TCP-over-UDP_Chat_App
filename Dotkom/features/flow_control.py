import threading
import time
from .segment import Segment, ACK, FIN

class SlidingWindowSender:
    def __init__(self, sock, dest_addr, window_size=4, timeout=1.0):
        self.sock = sock
        self.dest_addr = dest_addr
        self.window_size = window_size
        self.timeout = timeout
        self.base = 0
        self.next_seq = 0
        self.segments = []
        self.acknowledged = set()
        self.lock = threading.Lock()
        self.stop_ack_thread = False

    def send_data(self, data, src_port, dest_port, seq_start=0):
        # Split data into segments
        chunks = [data[i:i+Segment.MAX_PAYLOAD_SIZE] for i in range(0, len(data), Segment.MAX_PAYLOAD_SIZE)]
        seq = seq_start
        self.segments = []
        for chunk in chunks:
            self.segments.append(Segment(src_port, dest_port, seq_num=seq, payload=chunk))
            seq += len(chunk)
        total = len(self.segments)
        self.base = 0
        self.next_seq = 0
        self.acknowledged = set()

        # Now it's safe to print
        if self.segments:
            print(f"[CLIENT] Actually sending data segment seq={self.segments[self.next_seq].seq_num}")

        # Start ACK listener thread (non-daemon)
        self.stop_ack_thread = False
        ack_thread = threading.Thread(target=self._listen_for_acks)
        ack_thread.start()

        while self.base < total:
            self.lock.acquire()
            # Send all segments in window
            while self.next_seq < self.base + self.window_size and self.next_seq < total:
                print(f"[CLIENT] Sending segment seq={self.segments[self.next_seq].seq_num}, payload={self.segments[self.next_seq].payload!r}")
                self.sock.sendto(self.segments[self.next_seq].pack(), self.dest_addr)
                self.next_seq += 1
            self.lock.release()

            # Wait for ACK or timeout
            time.sleep(self.timeout)
            self.lock.acquire()
            # Retransmit unacknowledged segments in window
            for i in range(self.base, min(self.base + self.window_size, total)):
                if i not in self.acknowledged:
                    print(f"[CLIENT] Retransmitting segment seq={i}, payload={self.segments[i].payload!r}")
                    self.sock.sendto(self.segments[i].pack(), self.dest_addr)
            self.lock.release()

        # Signal the ACK thread to stop and wait for it to finish
        self.stop_ack_thread = True
        ack_thread.join()

    def _listen_for_acks(self):
        print("[DEBUG] Entering _listen_for_acks loop")
        while not self.stop_ack_thread:
            print("[DEBUG] Waiting to receive ACK/FIN...")
            try:
                data, _ = self.sock.recvfrom(128) # stuck client
                print("[DEBUG] Received data from socket")
            except OSError:
                print("[DEBUG] OSError caught, breaking loop")
                break
            seg = Segment.unpack(data)
            print(f"[DEBUG] Unpacked segment: flags={seg.flags}, ack_num={getattr(seg, 'ack_num', None)}")
            if seg.flags & ACK:
                print("[DEBUG] ACK flag detected")
                ack_num = seg.ack_num
                print(f"[DEBUG] ack_num = {ack_num}")
                self.lock.acquire()
                print("[DEBUG] Lock acquired")
                # Mark all segments whose data ends before ack_num as acknowledged (by index!)
                for i, segment in enumerate(self.segments):
                    seg_end = segment.seq_num + len(segment.payload)
                    print(f"[DEBUG] Checking segment {i}: seg_end={seg_end}")
                    if seg_end <= ack_num:
                        print(f"[DEBUG] Marking segment {i} as acknowledged")
                        self.acknowledged.add(i)  # <-- FIX: use index, not seg_end
                # Advance base to the next unacknowledged segment
                while (self.base < len(self.segments) and self.base in self.acknowledged):
                    print(f"[DEBUG] Advancing base from {self.base} to {self.base + 1}")
                    self.base += 1
                self.lock.release()
                print("[DEBUG] Lock released")
            if seg.flags & FIN:
                print("[DEBUG] FIN flag detected, breaking loop")
                break

class SlidingWindowReceiver:
    def __init__(self, sock, expected_seq=0):
        self.sock = sock
        self.expected_seq = expected_seq

    def receive_data(self, src_port, dest_port):
        received_data = []
        while True:
            print("[SERVER] Waiting for data segment...")  # <--- ADD THIS LINE
            data, addr = self.sock.recvfrom(128) #stuck di server 
            print("had received") 
            seg = Segment.unpack(data)
            if not seg.verify_checksum():
                print("Checksum error: segment dropped")
                continue

            if seg.flags & FIN:
                break
            if seg.seq_num == self.expected_seq:
                print(f"[SERVER] Received segment seq={seg.seq_num}, payload={seg.payload!r}")
                received_data.append(seg.payload)
                self.expected_seq += len(seg.payload)  # <-- INCREMENT BY PAYLOAD LENGTH
                # Send ACK
                ack_seg = Segment(src_port, dest_port, ack_num=self.expected_seq, flags=ACK)
                self.sock.sendto(ack_seg.pack(), addr)
                # Send ACK
                ack_seg = Segment(src_port, dest_port, ack_num=self.expected_seq, flags=ACK)
                self.sock.sendto(ack_seg.pack(), addr)
            else:
                # Resend last ACK
                ack_seg = Segment(src_port, dest_port, ack_num=self.expected_seq, flags=ACK)
                self.sock.sendto(ack_seg.pack(), addr)

        full_data = b''.join(received_data)
        # print(f"[SERVER] Full reassembled data: {full_data!r}")
        return full_data