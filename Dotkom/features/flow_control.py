"""
flow_control.py  –  Implementasi ARQ Go-Back-N untuk pengiriman (sender)
dan penerimaan (receiver).  Digunakan oleh BetterUDPSocket sebagai
layer “reliable” di atas UDP.

Invariant formal:
    • Window size “N”  > 0  (diberikan di konstruktor).
    • base ≤ next_seq ≤ base+N  setiap saat.  (dipastikan via kunci mutex)
    • Setiap segmen disimpan sampai di-ACK → tidak ada kehilangan data.
    • Sender hanya maju (base++) bila acked[base] == True
      ⇒ seluruh data akhirnya terkirim secara berurutan (proof by
      induction pada monotonicity base).

Timeout retransmisi:
    • Jika t_now − timer_start > timeout, seluruh window [base, base+N)
      disiar-ulang (Go-Back-N).
"""

from __future__ import annotations
import socket
import threading
import time
from typing import List

from .segment import Segment, ACK, FIN, MAX_PAYLOAD_SIZE, MAX_HEADER_SIZE

# =========================================================================== #
#  Sender: Go-Back-N
# =========================================================================== #
class GoBackNSender:
    def __init__(self,
                 sock: socket.socket,
                 remote_addr: tuple[str, int],
                 *,
                 window_size: int = 4,
                 timeout: float = 1.0) -> None:
        self.sock = sock
        self.remote_addr = remote_addr
        self.N = max(1, window_size)
        self.timeout = timeout

    # --------------------------------------------------------------------- #
    def _make_segments(self,
                       data: bytes,
                       src_port: int,
                       dest_port: int,
                       seq_start: int) -> List[Segment]:
        """Belah data jadi segmen ber-header; segmen[i].seq_num = offset."""
        parts = [
            data[i: i + MAX_PAYLOAD_SIZE]
            for i in range(0, len(data), MAX_PAYLOAD_SIZE)
        ]
        segs = []
        offset = seq_start
        for part in parts:
            segs.append(Segment(src_port, dest_port, seq_num=offset,
                                payload=part))
            offset += len(part)
        return segs

    # --------------------------------------------------------------------- #
    def send_data(self,
                  data: bytes,
                  src_port: int,
                  dest_port: int,
                  *,
                  seq_start: int = 0) -> None:
        segs = self._make_segments(data, src_port, dest_port, seq_start)
        total = len(segs)
        base = 0
        next_seq = 0
        acked = [False] * total
        lock = threading.Lock()
        timer_start = None

        # --------------- listener thread (ACK) ---------------------------
        def ack_listener():
            nonlocal base, timer_start
            bufsize = MAX_HEADER_SIZE + MAX_PAYLOAD_SIZE
            while base < total:
                try:
                    raw, addr = self.sock.recvfrom(bufsize)
                except socket.timeout:
                    continue
                if addr != self.remote_addr:
                    continue
                seg = Segment.unpack(raw)
                if not (seg.flags & ACK):
                    continue
                ack_num = seg.ack_num
                with lock:
                    for i, s in enumerate(segs):
                        if s.seq_num + len(s.payload) <= ack_num:
                            acked[i] = True
                    while base < total and acked[base]:
                        base += 1
                        timer_start = time.time()

        threading.Thread(target=ack_listener, daemon=True).start()

        # --------------- main send loop ----------------------------------
        timer_start = time.time()
        while base < total:
            with lock:
                # kirim segmen dalam window
                while next_seq < base + self.N and next_seq < total:
                    self.sock.sendto(segs[next_seq].pack(), self.remote_addr)
                    if next_seq == base:
                        timer_start = time.time()
                    next_seq += 1

            time.sleep(0.01)  # cooperative yield

            # timeout -> retransmit window from base
            if time.time() - timer_start > self.timeout:
                with lock:
                    for i in range(base, min(base + self.N, total)):
                        self.sock.sendto(segs[i].pack(), self.remote_addr)
                    timer_start = time.time()

        # --------------- graceful FIN / FIN-ACK --------------------------
        # fin_seq = segs[-1].seq_num + len(segs[-1].payload) if segs else seq_start
        # fin = Segment(src_port, dest_port, seq_num=fin_seq, flags=FIN)
        # self.sock.sendto(fin.pack(), self.remote_addr)
# 
        # # tunggu ACK untuk FIN
        # while True:
        #     try:
        #         bufsize = MAX_HEADER_SIZE + MAX_PAYLOAD_SIZE
        #         raw, addr = self.sock.recvfrom(bufsize)
        #     except socket.timeout:
        #         # kirim ulang FIN
        #         self.sock.sendto(fin.pack(), self.remote_addr)
        #         continue
        #     if addr != self.remote_addr:
        #         continue
        #     seg = Segment.unpack(raw)
        #     if (seg.flags & ACK) and seg.ack_num == fin_seq + 1:
        #         break

# =========================================================================== #
#  Receiver: Go-Back-N
# =========================================================================== #
class GoBackNReceiver:
    def __init__(self,
                 sock: socket.socket,
                 remote_addr: tuple[str, int]) -> None:
        self.sock = sock
        self.remote_addr = remote_addr

    # --------------------------------------------------------------------- #
    def receive_data(self,
                     src_port: int,
                     dest_port: int,
                     *,
                     expected_seq: int = 0) -> bytes:
        bufsize = MAX_HEADER_SIZE + MAX_PAYLOAD_SIZE
        self.sock.settimeout(3.0)
        out: List[bytes] = []
        Rn = expected_seq

        while True:
            try:
                raw, addr = self.sock.recvfrom(bufsize)
            except socket.timeout:
                continue
            if addr != self.remote_addr:
                continue
            seg = Segment.unpack(raw)

            # FIN diterima → kirim ACK, break
            if seg.flags & FIN:
                ack = Segment(src_port, dest_port,
                              ack_num=seg.seq_num + 1,
                              flags=ACK)
                self.sock.sendto(ack.pack(), addr)
                break

            # segmen sesuai urutan + checksum valid
            if seg.seq_num == Rn and seg.verify_checksum():
                out.append(seg.payload)
                Rn += len(seg.payload)

            # kirim ACK kumulatif
            ack = Segment(src_port, dest_port, ack_num=Rn, flags=ACK)
            self.sock.sendto(ack.pack(), addr)

        # FIN balasan → tutup sesi
        fin = Segment(src_port, dest_port, seq_num=Rn, flags=FIN)
        self.sock.sendto(fin.pack(), self.remote_addr)
        # tunggu ACK
        while True:
            try:
                raw, addr = self.sock.recvfrom(bufsize)
            except socket.timeout:
                self.sock.sendto(fin.pack(), self.remote_addr)
                continue
            if addr != self.remote_addr:
                continue
            seg = Segment.unpack(raw)
            if (seg.flags & ACK) and seg.ack_num == Rn + 1:
                break

        return b"".join(out)
