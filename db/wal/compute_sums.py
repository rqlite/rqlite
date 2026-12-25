# Python program to computer WAL checksums indepedently for test purposes

import struct

def wal_checksum(byte_order: str, s0: int, s1: int, data: bytes) -> tuple[int, int]:
    """Compute SQLite's running WAL checksum over an 8-byte-aligned buffer.
    byte_order: '<' for little-endian, '>' for big-endian.
    """
    if len(data) % 8 != 0:
        raise ValueError("data length must be a multiple of 8")
  
    fmt = f"{byte_order}II"
    for i in range(0, len(data), 8):
        w0, w1 = struct.unpack_from(fmt, data, i)
        s0 = (s0 + w0 + s1) & 0xFFFFFFFF
        s1 = (s1 + w1 + s0) & 0xFFFFFFFF 
    return s0, s1 
  
  
if __name__ == "__main__":
    data = bytes(range(16)) 
    s0, s1 = 0x12345678, 0x9ABCDEF0 

    for name, order in [("little", "<"), ("big", ">")]:
        c0, c1 = wal_checksum(order, s0, s1, data) 
        print(f"{name:6s}: 0x{c0:08x}, 0x{c1:08x}") 

