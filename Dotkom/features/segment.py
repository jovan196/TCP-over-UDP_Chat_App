"""
segment.py  –  Struktur segmen “TCP-like” + checksum 16-bit.

Formal invariants:
  • Header panjang tetap 18 byte (17 byte header + 1 byte padding).
  • Checksum dihitung atas header (dengan field checksum=0) + payload
    menggunakan ones-complement 16-bit (RFC 1071).  verify_checksum()
    ⇔ calculate_checksum()==checksum   (bukti langsung).

Layout header (network-byte-order / big-endian):
  0-1   : src_port      (uint16)
  2-3   : dest_port     (uint16)
  4-7   : seq_num       (uint32)
  8-11  : ack_num       (uint32)
  12-13 : checksum      (uint16)
  14-15 : window        (uint16)   – opsional (0=tak digunakan)
  16    : flags         (uint8)    – bit-mask SYN, ACK, FIN
  17    : padding       (0x00 agar header genap 2 byte)
"""

import struct
from typing import ClassVar

# --- flag bit-mask ------------------------------------------------------------
SYN:   ClassVar[int] = 0b00000010  # 2
FIN:   ClassVar[int] = 0b00000001  # 1
ACK:   ClassVar[int] = 0b00010000  # 16

# --- konstanta ukuran ---------------------------------------------------------
MAX_PAYLOAD_SIZE: ClassVar[int] = 64    # ≤ 64 B per spesifikasi tugas
MAX_HEADER_SIZE:  ClassVar[int] = 18    # header + padding

# --- batasan field (mask 2-komplemen) -----------------------------------------
_U16 = 0xFFFF
_U32 = 0xFFFFFFFF

class Segment:
    """Objek immutable setelah dibuat (kecuali field checksum saat packing)."""

    __slots__ = (
        "src_port", "dest_port",
        "seq_num", "ack_num",
        "checksum", "window", "flags", "payload"
    )

    def __init__(
        self,
        src_port: int,
        dest_port: int,
        seq_num: int = 0,
        ack_num: int = 0,
        checksum: int = 0,
        window: int = 0,
        flags: int = 0,
        payload: bytes = b"",
    ) -> None:
        # mask agar selalu sesuai bit-width
        self.src_port = src_port & _U16
        self.dest_port = dest_port & _U16
        self.seq_num = seq_num & _U32
        self.ack_num = ack_num & _U32
        self.checksum = checksum & _U16
        self.window = window & _U16
        self.flags = flags & 0xFF
        self.payload = payload or b""

    # ------------------------------------------------------------------------- #
    #  Checksum (RFC 1071)
    # ------------------------------------------------------------------------- #
    def _ones_complement_sum(self, data: bytes) -> int:
        s = 0
        # proses per 16 bit
        for i in range(0, len(data), 2):
            word = data[i] << 8 | (data[i + 1] if i + 1 < len(data) else 0)
            s = (s + word) & 0xFFFF
        # fold carry
        return (s >> 16) + (s & 0xFFFF)

    def calculate_checksum(self) -> int:
        # simpan nilai lama
        old = self.checksum
        self.checksum = 0
        pseudo = self.pack(include_checksum=False)
        s = self._ones_complement_sum(pseudo)
        s = self._ones_complement_sum(struct.pack("!H", s))
        chksum = (~s) & 0xFFFF
        self.checksum = old
        return chksum

    def verify_checksum(self) -> bool:
        return self.checksum == self.calculate_checksum()

    # ------------------------------------------------------------------------- #
    #  Serialisasi
    # ------------------------------------------------------------------------- #
    _HDR_STRUCT = struct.Struct("!HHIIHHB")  # 17 byte
    _PAD = b"\x00"

    def pack(self, *, include_checksum: bool = True) -> bytes:
        if include_checksum:
            self.checksum = self.calculate_checksum()
        hdr = self._HDR_STRUCT.pack(
            self.src_port,
            self.dest_port,
            self.seq_num,
            self.ack_num,
            self.checksum,
            self.window,
            self.flags,
        )
        return hdr + self._PAD + self.payload

    @classmethod
    def unpack(cls, data: bytes) -> "Segment":
        if len(data) < MAX_HEADER_SIZE:
            raise ValueError("Segmen terlalu pendek")

        # pisah header & payload
        hdr, payload = data[:17], data[18:]
        src_port, dest_port, seq_num, ack_num, checksum, window, flags = \
            cls._HDR_STRUCT.unpack(hdr)
        seg = cls(src_port, dest_port, seq_num, ack_num,
                  checksum, window, flags, payload)
        return seg

    # ------------------------------------------------------------------------- #
    #  Representasi
    # ------------------------------------------------------------------------- #
    def __repr__(self) -> str:
        flag_str = "|".join(
            n for n,b in (("SYN",SYN),("ACK",ACK),("FIN",FIN)) if self.flags & b
        ) or "NONE"
        return (
            f"Segment(src={self.src_port}, dst={self.dest_port}, "
            f"seq={self.seq_num}, ack={self.ack_num}, "
            f"flags={flag_str}, len={len(self.payload)})"
        )
