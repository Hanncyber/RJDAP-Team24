import argparse
import os
import socket
import struct
import threading
import time

from protocol.header import (Packet, ProtocolError, Reassembler,
                             pack_packets, unpack_packet)
from protocol.logger import PacketLogger
from protocol.messages import (ACK_RESULT, FLAG_COMPUTE_TIME, FLAG_NO_MORE_TASKS,
                               HEARTBEAT, JOIN_ACK, TASK_DISPATCH, TASK_RESULT,
                               WORKER_JOIN, pack_result, unpack_task)
from worker.compute import compute_task


def run(host, port, log_path, timeout, max_retries, heartbeat, idle_timeout, stats_path=None):
    os.makedirs(os.path.dirname(os.path.abspath(log_path)), exist_ok=True)
    if stats_path:
        os.makedirs(os.path.dirname(os.path.abspath(stats_path)), exist_ok=True)
    server = (socket.gethostbyname(host), port)
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    log = PacketLogger(log_path)
    reassembler = Reassembler()
    worker_id = 0

    def send(msg_type, task_id=0, attempt=0, payload=b'', flags=0):
        datagrams = pack_packets(msg_type, worker_id, task_id, attempt, payload, flags)
        for raw in datagrams:
            sock.sendto(raw, server)
            pkt = unpack_packet(raw) if len(datagrams) > 1 else Packet(
                msg_type, flags, worker_id, task_id, attempt, payload)
            log.log('SEND', pkt, server)

    def receive(wait):
        deadline = time.time() + wait
        while True:
            remaining = deadline - time.time()
            if remaining <= 0:
                return None
            sock.settimeout(remaining)
            try:
                data, addr = sock.recvfrom(2048)
            except socket.timeout:
                return None
            except ConnectionResetError:
                continue                       # windows: server port not open yet
            if addr != server:
                continue
            try:
                pkt = unpack_packet(data)
            except ProtocolError:
                continue                       # corrupted packet, drop it
            log.log('RECV', pkt, addr)
            full = reassembler.feed(pkt)
            if full is not None:
                return full

    pending = None
    for _ in range(max_retries * 5):
        send(WORKER_JOIN)
        reply = receive(timeout)
        if reply is not None and reply.msg_type in (JOIN_ACK, TASK_DISPATCH):
            worker_id = reply.worker_id
            if reply.msg_type == TASK_DISPATCH:
                pending = reply
            break
    else:
        print('Worker: no answer from server, giving up.')
        log.close()
        sock.close()
        return False

    stop_heartbeat = threading.Event()
    if heartbeat > 0:
        def beat():
            while not stop_heartbeat.wait(heartbeat):
                try:
                    send(HEARTBEAT)
                except OSError:
                    pass
        threading.Thread(target=beat, daemon=True).start()

    tasks_done = 0
    total_compute_s = 0.0
    last_task_id = None
    last_result = None
    run_start = time.perf_counter()
    ok = True
    try:
        if reply.msg_type == JOIN_ACK and reply.flags & FLAG_NO_MORE_TASKS:
            return True
        while True:
            if pending is not None:
                pkt, pending = pending, None
            else:
                pkt = receive(idle_timeout)
                if pkt is None:
                    print('Worker %d: no task received for %.0f s, stopping.'
                          % (worker_id, idle_timeout))
                    ok = False
                    break
            if pkt.msg_type == ACK_RESULT:
                if pkt.flags & FLAG_NO_MORE_TASKS:
                    break
                continue
            if pkt.msg_type != TASK_DISPATCH:
                continue

            if pkt.task_id == last_task_id and last_result is not None:
                result = last_result
            else:
                try:
                    start, end, digest = unpack_task(pkt.payload)
                except struct.error:
                    continue
                t0 = time.perf_counter()
                found, value = compute_task(start, end, digest)
                compute_s = time.perf_counter() - t0
                total_compute_s += compute_s
                result = pack_result(found, value, int(compute_s * 1_000_000))
                last_task_id = pkt.task_id
                last_result = result

            # send result and retry with backoff until ack or next task arrives
            answer = None
            for retry in range(max_retries):
                send(TASK_RESULT, pkt.task_id, pkt.attempt, result, flags=FLAG_COMPUTE_TIME)
                wait = min(timeout * (1.5 ** retry), 1.0)
                deadline = time.time() + wait
                while answer is None:
                    reply = receive(deadline - time.time())
                    if reply is None:
                        break
                    if reply.msg_type == ACK_RESULT and (
                            reply.task_id == pkt.task_id or (reply.flags & FLAG_NO_MORE_TASKS)):
                        answer = reply
                    elif reply.msg_type == TASK_DISPATCH and reply.task_id != pkt.task_id:
                        answer = reply         # implicit ack from server
                if answer is not None:
                    break
            if answer is None:
                print('Worker %d: no ACK for task %d, giving up.' % (worker_id, pkt.task_id))
                ok = False
                break
            tasks_done += 1
            if answer.msg_type == TASK_DISPATCH:
                pending = answer
            elif answer.flags & FLAG_NO_MORE_TASKS:
                break
    finally:
        total_elapsed_s = time.perf_counter() - run_start
        idle_ms = max(0.0, (total_elapsed_s - total_compute_s) * 1000.0)
        stop_heartbeat.set()
        log.close()
        sock.close()
        if stats_path:
            with open(stats_path, 'w') as f:
                f.write('worker_id,tasks_done,compute_time_ms,idle_time_ms,total_time_ms\n')
                f.write('%d,%d,%.3f,%.3f,%.3f\n' % (
                    worker_id, tasks_done, total_compute_s * 1000.0,
                    idle_ms, total_elapsed_s * 1000.0))
    print('Worker %d finished: %d tasks computed, idle %.1f ms'
          % (worker_id, tasks_done, idle_ms), flush=True)
    return ok


def main():
    ap = argparse.ArgumentParser(description='RJDAP worker')
    ap.add_argument('--server', default='localhost')
    ap.add_argument('--port', type=int, default=12000)
    ap.add_argument('--log', default='logs/worker.csv')
    ap.add_argument('--stats', default='')
    ap.add_argument('--timeout', type=float, default=0.2, help='seconds to wait for an ACK')
    ap.add_argument('--max-retries', type=int, default=15)
    ap.add_argument('--heartbeat', type=float, default=1.0, help='seconds; 0 turns it off')
    ap.add_argument('--idle-timeout', type=float, default=15.0)
    args = ap.parse_args()
    ok = run(args.server, args.port, args.log, args.timeout, args.max_retries,
             args.heartbeat, args.idle_timeout, args.stats or None)
    raise SystemExit(0 if ok else 1)


if __name__ == '__main__':
    main()
