import struct

# Flag constants (1 byte, use bitwise OR to combine)
SYN = 0b00000010  # 2
FIN = 0b00000001  # 1
ACK = 0b00010000  # 16

class Segment:
    MAX_PAYLOAD_SIZE = 64

    def __init__(self, src_port, dest_port, seq_num=0, ack_num=0, checksum=0, window=0, flags=0, payload=b''): 
        self.src_port = src_port & 0xFFFF # 2 Byte
        self.dest_port = dest_port & 0xFFFF # 2 Byte
        self.seq_num = seq_num & 0xFFFFFFFF # 4 Byte
        self.ack_num = ack_num & 0xFFFFFFFF # 4 Byte
        self.checksum = checksum & 0xFFFF # 2 Byte
        self.window = window & 0xFFFF # 2 Byte
        self.flags = flags & 0xFF # 1 Byte
        self.payload = payload

    def calculate_checksum(self):
        # Temporarily set checksum to 0 for calculation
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
        self.checksum = original_checksum  # Restore original value
        return checksum

    def pack(self, include_checksum=True):
        if include_checksum:
            self.checksum = self.calculate_checksum()
        else:
            self.checksum = 0
        header = struct.pack('!HHIIHHBx',
                            self.src_port, self.dest_port,
                            self.seq_num, self.ack_num,
                            self.checksum, self.window, self.flags)
        # Debug print
        print(f"[PACK] src:{self.src_port} dst:{self.dest_port} seq:{self.seq_num} ack:{self.ack_num} flags:{self.flags} checksum:{self.checksum} payload_len:{len(self.payload)}")
        return header + self.payload

    @classmethod
    def unpack(cls, data):
        print("unpacking...")
        header = data[:18]
        payload = data[18:]
        src_port, dest_port, seq_num, ack_num, checksum, window, flags = struct.unpack('!HHIIHHBx', header)
        # Debug print
        print(f"[UNPACK] src:{src_port} dst:{dest_port} seq:{seq_num} ack:{ack_num} flags:{flags} checksum:{checksum} payload_len:{len(payload)}")
        segment = cls(src_port, dest_port, seq_num, ack_num, checksum, window, flags, payload)
        return segment

    def verify_checksum(self):
        calculated = self.calculate_checksum()
        # Debug print
        print(f"[CHECKSUM] received:{self.checksum} calculated:{calculated} match:{self.checksum == calculated}")
        return self.checksum == calculated