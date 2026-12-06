import socket, struct, sys, time

def encode_name(name):
    out=b''
    for label in name.rstrip('.').split('.'):
        out += bytes([len(label)]) + label.encode()
    return out + b'\x00'

def build_query(qname, qtype=12):
    tid = 0
    flags = 0
    counts = struct.pack('!HHHH', 1, 0, 0, 0)
    return struct.pack('!HH', tid, flags) + counts + encode_name(qname) + struct.pack('!HH', qtype, 1)

def read_name(buf, off):
    labels=[]
    while True:
        l = buf[off]
        if l == 0:
            off += 1
            break
        if l & 0xC0 == 0xC0:
            ptr = struct.unpack('!H', buf[off:off+2])[0] & 0x3FFF
            sub, _ = read_name(buf, ptr)
            labels.append(sub)
            off += 2
            return '.'.join([x for x in labels if x]), off
        labels.append(buf[off+1:off+1+l].decode('utf8','replace'))
        off += 1 + l
    return '.'.join(labels), off

def parse(buf):
    tid, flags, qd, an, ns, ar = struct.unpack('!HHHHHH', buf[:12])
    off = 12
    for _ in range(qd):
        _, off = read_name(buf, off)
        off += 4
    out=[]
    for _ in range(an+ns+ar):
        name, off = read_name(buf, off)
        if off+10 > len(buf): break
        t, c, ttl, rdl = struct.unpack('!HHIH', buf[off:off+10])
        off += 10
        rdata = buf[off:off+rdl]
        off += rdl
        val=None
        if t == 12:
            val, _ = read_name(buf, off-rdl)
        elif t == 33:
            pri, w, port = struct.unpack('!HHH', rdata[:6])
            host, _ = read_name(buf, off-rdl+6)
            val = f'{host}:{port}'
        elif t == 16:
            i=0; parts=[]
            while i < len(rdata):
                l = rdata[i]
                parts.append(rdata[i+1:i+1+l].decode('utf8','replace'))
                i += 1+l
            val = ' '.join(parts)
        elif t == 1:
            val = '.'.join(str(b) for b in rdata)
        out.append((name, t, val))
    return out

s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM, socket.IPPROTO_UDP)
s.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
s.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, 1)
s.settimeout(4)
s.sendto(build_query('_hap._tcp.local'), ('224.0.0.251', 5353))
end = time.time() + 5
seen = {}
try:
    while time.time() < end:
        data, addr = s.recvfrom(9000)
        for name, t, val in parse(data):
            if 'hap' in name or (t==33 and val):
                seen[(name,t)] = val
except socket.timeout:
    pass
for (name,t), val in sorted(seen.items()):
    print(f'{name} type={t} {val}')
