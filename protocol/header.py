import struct
import time
from collections import namedtuple

from protocol.checksum import crc32
from protocol.messages import FLAG_FRAGMENT, MSG_NAMES

MAGIC = 0x524A
VERSION = 1
MAX_PAYLOAD = 512
FRAG_HDR_FMT = '!BB'
MAX_FRAG_DATA = MAX_PAYLOAD - 2

HEADER_FMT = '!HBBBHIBHI'
HEADER_SIZE = struct.calcsize(HEADER_FMT)  # 18 bytes

Packet = namedtuple('Packet', 'msg_type flags worker_id task_id attempt payload')


class ProtocolError(Exception):
    """3ashan n2fsh el corrupted packets w n drop the packet."""


def pack_packet(msg_type, worker_id=0, task_id=0, attempt=0, payload=b'', flags=0):
    if len(payload) > MAX_PAYLOAD:
        raise ValueError('payload too large')
    head = struct.pack(HEADER_FMT, MAGIC, VERSION, msg_type, flags,
                       worker_id, task_id, attempt, len(payload), 0)
    checksum = crc32(head + payload)
    return head[:-4] + struct.pack('!I', checksum) + payload


def pack_packets(msg_type, worker_id=0, task_id=0, attempt=0, payload=b'', flags=0):
    # split payloads over 512 bytes into fragments with a 2-byte frag header
    if len(payload) <= MAX_PAYLOAD:
        return [pack_packet(msg_type, worker_id, task_id, attempt, payload, flags)]
    chunks = [payload[i:i + MAX_FRAG_DATA] for i in range(0, len(payload), MAX_FRAG_DATA)]
    if len(chunks) > 255:
        raise ValueError('too many fragments')
    count = len(chunks)
    out = []
    for idx, chunk in enumerate(chunks):
        frag_payload = struct.pack(FRAG_HDR_FMT, idx, count) + chunk
        out.append(pack_packet(msg_type, worker_id, task_id, attempt,
                               frag_payload, flags | FLAG_FRAGMENT))
    return out


def unpack_packet(data):
    if len(data) < HEADER_SIZE:
        raise ProtocolError('packet shorter than header')
    magic, ver, mtype, flags, wid, tid, att, plen, checksum = struct.unpack(
        HEADER_FMT, data[:HEADER_SIZE])
    if magic != MAGIC:
        raise ProtocolError('bad magic')
    if ver != VERSION:
        raise ProtocolError('unsupported version %d' % ver)
    if mtype not in MSG_NAMES:
        raise ProtocolError('unknown message type %d' % mtype)
    payload = data[HEADER_SIZE:]
    if len(payload) != plen or plen > MAX_PAYLOAD:
        raise ProtocolError('bad payload length')
    zeroed = data[:HEADER_SIZE - 4] + b'\x00\x00\x00\x00'
    if crc32(zeroed + payload) != checksum:
        raise ProtocolError('checksum mismatch')
    return Packet(mtype, flags, wid, tid, att, payload)


class Reassembler:
    def __init__(self, timeout=5.0):
        self.timeout = timeout
        self._buf = {}  # (msg_type, worker_id, task_id, attempt) -> (ts, count, chunks)

    def cleanup(self):
        now = time.time()
        expired = [k for k, v in self._buf.items() if now - v[0] > self.timeout]
        for k in expired:
            del self._buf[k]

    def feed(self, pkt):
        self.cleanup()
        if not (pkt.flags & FLAG_FRAGMENT):
            return pkt
        if len(pkt.payload) < 2:
            return None
        idx, count = struct.unpack(FRAG_HDR_FMT, pkt.payload[:2])
        if count == 0 or idx >= count:
            return None
        key = (pkt.msg_type, pkt.worker_id, pkt.task_id, pkt.attempt)
        entry = self._buf.get(key)
        if entry is None:
            entry = (time.time(), count, {})
            self._buf[key] = entry
        if entry[1] != count:
            return None
        if idx not in entry[2]:
            entry[2][idx] = pkt.payload[2:]
        if len(entry[2]) < count:
            return None
        del self._buf[key]
        full = b''.join(entry[2][i] for i in range(count))
        return Packet(pkt.msg_type, pkt.flags & ~FLAG_FRAGMENT,
                      pkt.worker_id, pkt.task_id, pkt.attempt, full)