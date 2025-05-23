import struct

SYN = 0b00000010  # 2
FIN = 0b00000001  # 1
ACK = 0b00010000  # 16

PORT_BITS = 16
SEQ_BITS = 32
ACK_BITS = 32
CHECKSUM_BITS = 16
WINDOW_BITS = 16
FLAGS_BITS = 8

PORT_MAX = 2**PORT_BITS - 1
SEQ_MAX = 2**SEQ_BITS - 1
ACK_MAX = 2**ACK_BITS - 1
CHECKSUM_MAX = 2**CHECKSUM_BITS - 1
WINDOW_MAX = 2**WINDOW_BITS - 1
FLAGS_MAX = 2**FLAGS_BITS - 1

MAX_HEADER_SIZE = 18
MAX_PAYLOAD_SIZE = 64

class Segment:
    def __init__(self, src_port, dest_port, seq_num=0, ack_num=0, checksum=0, window=0, flags=0, payload=b''): 
        self.src_port = src_port & PORT_MAX
        self.dest_port = dest_port & PORT_MAX
        self.seq_num = seq_num & SEQ_MAX
        self.ack_num = ack_num & ACK_MAX
        self.checksum = checksum & CHECKSUM_MAX
        self.window = window & WINDOW_MAX
        self.flags = flags & FLAGS_MAX
        self.payload = payload

    def calculate_checksum(self):
        original_checksum = self.checksum
        self.checksum = 0
        data = self.pack(include_checksum=False)
        s = 0
        for i in range(0, len(data), 2):
            word = data[i] << 8
            if i+1 < len(data):
                word += data[i+1]
            s += word
            s = (s & 0xFFFF) + (s >> 16)
        checksum = ~s & 0xFFFF
        self.checksum = original_checksum
        return checksum

    def pack(self, include_checksum=True):
        if include_checksum:
            self.checksum = self.calculate_checksum()
        else:
            self.checksum = 0
        header = struct.pack('!HHIIHHBx', self.src_port, self.dest_port, self.seq_num, self.ack_num, self.checksum, self.window, self.flags)
        return header + self.payload

    @classmethod
    def unpack(cls, data):
        header = data[:18]
        payload = data[18:]
        src_port, dest_port, seq_num, ack_num, checksum, window, flags = struct.unpack('!HHIIHHBx', header)
        segment = cls(src_port, dest_port, seq_num, ack_num, checksum, window, flags, payload)
        return segment

    def verify_checksum(self):
        calculated = self.calculate_checksum()
        return self.checksum == calculated