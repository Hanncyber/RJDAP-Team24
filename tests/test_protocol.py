import time

from protocol.header import (HEADER_SIZE, ProtocolError, Reassembler,
                             pack_packet, pack_packets, unpack_packet)
from protocol.messages import (FLAG_COMPUTE_TIME, TASK_DISPATCH, TASK_RESULT,
                               digest_of, pack_result, pack_task,
                               unpack_result, unpack_result_timed, unpack_task)
from worker.compute import compute_task


def main():
    target = digest_of(4242)
    raw = pack_packet(TASK_DISPATCH, worker_id=2, task_id=17, attempt=1,
                      payload=pack_task(4000, 5000, target))
    assert len(raw) == HEADER_SIZE + 48

    pkt = unpack_packet(raw)
    assert (pkt.msg_type, pkt.worker_id, pkt.task_id, pkt.attempt) == (TASK_DISPATCH, 2, 17, 1)

    start, end, digest = unpack_task(pkt.payload)
    assert compute_task(start, end, digest) == (True, 4242)
    assert compute_task(0, 100, digest) == (False, 0)

    # phase 1 result (no compute time) and phase 2 timed result
    res = unpack_packet(pack_packet(TASK_RESULT, 2, 17, 1, pack_result(True, 4242)))
    assert unpack_result(res.payload) == (True, 4242)
    assert unpack_result_timed(res.payload, res.flags) == (True, 4242, None)

    res2 = unpack_packet(pack_packet(TASK_RESULT, 2, 17, 1,
                                     pack_result(True, 4242, 1350),
                                     flags=FLAG_COMPUTE_TIME))
    assert unpack_result_timed(res2.payload, res2.flags) == (True, 4242, 1350)

    # corruption check
    corrupted = bytearray(raw)
    corrupted[-1] ^= 0xFF
    try:
        unpack_packet(bytes(corrupted))
    except ProtocolError:
        pass
    else:
        raise SystemExit('FAIL: corruption not detected')

    # fragmentation check (payload > 512 bytes, out of order + duplicate fragment)
    big_payload = bytes(i % 256 for i in range(1200))
    frags = pack_packets(TASK_DISPATCH, worker_id=1, task_id=9, attempt=1, payload=big_payload)
    assert len(frags) == 3
    for f in frags:
        assert len(f) <= HEADER_SIZE + 512

    reasm = Reassembler(timeout=0.1)
    assert reasm.feed(unpack_packet(frags[2])) is None
    assert reasm.feed(unpack_packet(frags[0])) is None
    assert reasm.feed(unpack_packet(frags[0])) is None   # duplicate ignored
    rebuilt = reasm.feed(unpack_packet(frags[1]))
    assert rebuilt is not None and rebuilt.payload == big_payload

    # incomplete fragment expires after timeout
    assert reasm.feed(unpack_packet(frags[0])) is None
    time.sleep(0.15)
    reasm.cleanup()
    assert len(reasm._buf) == 0

    print('header size: %d bytes - all protocol tests passed' % HEADER_SIZE)


if __name__ == '__main__':
    main()
