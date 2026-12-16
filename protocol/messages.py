import hashlib
import struct

WORKER_JOIN = 0
JOIN_ACK = 1        # we added this to know Worker id
HEARTBEAT = 2
TASK_DISPATCH = 3
TASK_RESULT = 4
ACK_RESULT = 5

MSG_NAMES = {
    WORKER_JOIN: 'WORKER_JOIN',
    JOIN_ACK: 'JOIN_ACK',
    HEARTBEAT: 'HEARTBEAT',
    TASK_DISPATCH: 'TASK_DISPATCH',
    TASK_RESULT: 'TASK_RESULT',
    ACK_RESULT: 'ACK_RESULT',
}

FLAG_NO_MORE_TASKS = 0x01
FLAG_FRAGMENT = 0x02
FLAG_COMPUTE_TIME = 0x04

TASK_FMT = '!QQ32s'
RESULT_FMT = '!BQ'
RESULT_TIMED_FMT = '!BQI'


def pack_task(start, end, target_digest):
    return struct.pack(TASK_FMT, start, end, target_digest)


def unpack_task(payload):
    return struct.unpack(TASK_FMT, payload)


def pack_result(found, value, compute_us=None):
    if compute_us is None:
        return struct.pack(RESULT_FMT, 1 if found else 0, value)
    return struct.pack(RESULT_TIMED_FMT, 1 if found else 0, value, int(compute_us))


def unpack_result(payload):
    found, value = struct.unpack(RESULT_FMT, payload[:9])
    return bool(found), value


def unpack_result_timed(payload, flags=0):
    if (flags & FLAG_COMPUTE_TIME) and len(payload) == 13:
        found, value, compute_us = struct.unpack(RESULT_TIMED_FMT, payload)
        return bool(found), value, compute_us
    found, value = struct.unpack(RESULT_FMT, payload)
    return bool(found), value, None


def digest_of(n):
    """SHA-256 of the 8-byte big-endian encoding of n. The server uses this to build task targets."""
    return hashlib.sha256(n.to_bytes(8, 'big')).digest()