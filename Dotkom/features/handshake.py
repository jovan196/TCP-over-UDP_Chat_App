import random
from .segment import Segment, SYN, ACK

def client_handshake(sock, server_addr, src_port, dest_port):
    x = 1
    syn_seg = Segment(src_port, dest_port, seq_num=x, flags=SYN)
    sock.sendto(syn_seg.pack(), server_addr)

    data, addr = sock.recvfrom(128)
    synack_seg = Segment.unpack(data)
    if not (synack_seg.flags & SYN and synack_seg.flags & ACK):
        return False, None

    y = synack_seg.seq_num
    if synack_seg.ack_num != x + 1:
        return False, None

    ack_seg = Segment(src_port, dest_port, seq_num=x+1, ack_num=y+1, flags=ACK)
    sock.sendto(ack_seg.pack(), server_addr)
    return True, x  # Return handshake success and initial seq num

def server_handshake(sock):
    # 1. Wait for SYN
    data, client_addr = sock.recvfrom(128)
    syn_seg = Segment.unpack(data)
    client_isn = syn_seg.seq_num
    if not (syn_seg.flags & SYN):
        return False, None

    x = syn_seg.seq_num  # Client's initial sequence number

    # 2. Send SYN-ACK with random seq_num y, ack_num = x+1
    y = 1
    synack_seg = Segment(
        syn_seg.dest_port, syn_seg.src_port,
        seq_num=y, ack_num=x+1,
        flags=SYN | ACK
    )
    sock.sendto(synack_seg.pack(), client_addr)

    # 3. Wait for ACK
    data, addr = sock.recvfrom(128)
    ack_seg = Segment.unpack(data)
    if not (ack_seg.flags & ACK):
        return False, None
    if ack_seg.ack_num != y + 1:
        return False, None

    return True, client_addr, client_isn