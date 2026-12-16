import argparse
import os
import socket
import time

from protocol.header import (Packet, ProtocolError, Reassembler,
                             pack_packets, unpack_packet)
from protocol.logger import PacketLogger
from protocol.messages import (ACK_RESULT, FLAG_NO_MORE_TASKS, HEARTBEAT, JOIN_ACK,
                               TASK_DISPATCH, TASK_RESULT, WORKER_JOIN,
                               pack_task, unpack_result_timed)
from server.task_queue import TaskQueue
from server.worker_registry import WorkerRegistry

LINGER_SECONDS = 2.0


class Server:
    def __init__(self, host, port, num_tasks, range_size, seed, log_path, results_path,
                 task_timeout=0.5, min_timeout=0.2, hb_timeout=2.5, metrics_path=None):
        paths = [log_path, results_path]
        if metrics_path:
            paths.append(metrics_path)
        for path in paths:
            os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self.sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        self.sock.bind((host, port))
        self.log = PacketLogger(log_path)
        self.queue = TaskQueue(num_tasks, range_size, seed)
        self.registry = WorkerRegistry()
        self.reassembler = Reassembler()
        self.results = {}
        self.results_file = open(results_path, 'w', buffering=1)
        self.results_file.write('task_id,worker_id,attempt,found,value,correct\n')
        self.metrics_path = metrics_path
        self.task_timeout = task_timeout
        self.min_timeout = min_timeout
        self.hb_timeout = hb_timeout
        self.reassigned = 0
        self.duplicates_dropped = 0
        self.malformed = 0
        self.wrong_results = 0
        self.last_worker = {}            # last worker that timed out on a task
        self.notified_done = False
        self.first_dispatch_time = None
        self.completion_time = None

    def send(self, msg_type, worker, task_id=0, attempt=0, payload=b'', flags=0):
        datagrams = pack_packets(msg_type, worker.worker_id, task_id, attempt, payload, flags)
        for raw in datagrams:
            self.sock.sendto(raw, worker.addr)
            pkt = unpack_packet(raw) if len(datagrams) > 1 else Packet(
                msg_type, flags, worker.worker_id, task_id, attempt, payload)
            self.log.log('SEND', pkt, worker.addr)

    def dispatch(self, worker):
        item = self.queue.next_task()
        if item is None:
            return False
        task, attempt = item
        self.send(TASK_DISPATCH, worker, task.task_id, attempt,
                  pack_task(task.start, task.end, task.digest))
        worker.current_task = task.task_id
        worker.current_attempt = attempt
        worker.dispatch_time = time.time()
        if self.first_dispatch_time is None:
            self.first_dispatch_time = worker.dispatch_time
        return True

    def dispatch_idle(self):
        while self.queue.has_pending:
            idle = self.registry.idle_workers()
            if not idle:
                break
            next_tid = self.queue.pending[0]
            avoid = self.last_worker.get(next_tid)
            others = [w for w in idle if w.worker_id != avoid]
            if others:
                chosen = others[0]
            elif avoid is not None and self.registry.alive_count() > 1:
                # let another worker finish and pick it up instead of sending back to a slow/dead one
                break
            else:
                chosen = idle[0]
            if not self.dispatch(chosen):
                break

    def resend_dispatch(self, worker):
        task = self.queue.tasks[worker.current_task]
        self.send(TASK_DISPATCH, worker, task.task_id, worker.current_attempt,
                  pack_task(task.start, task.end, task.digest))
        worker.dispatch_time = time.time()

    def notify_all_done(self, exclude_id=None):
        for w in self.registry.workers.values():
            if w.alive and w.worker_id != exclude_id:
                self.send(ACK_RESULT, w, flags=FLAG_NO_MORE_TASKS)

    def check_timeouts(self):
        now = time.time()
        for w in self.registry.check_dead(now, self.hb_timeout):
            if w.current_task is not None:
                tid = w.current_task
                w.current_task = None
                w.dispatch_time = None
                if self.queue.requeue(tid):
                    self.reassigned += 1
                    self.last_worker[tid] = w.worker_id

        for w in self.registry.workers.values():
            if w.current_task is None or w.dispatch_time is None:
                continue
            if w.current_task in self.queue.done:
                w.current_task = None
                w.dispatch_time = None
                continue
            limit = w.task_timeout(self.task_timeout, self.min_timeout)
            if now - w.dispatch_time > limit:
                tid = w.current_task
                w.current_task = None
                w.dispatch_time = None
                w.timeouts += 1
                if w.timeouts >= 3 and now - w.last_seen > self.hb_timeout * 0.5:
                    w.alive = False
                if self.queue.requeue(tid):
                    self.reassigned += 1
                    self.last_worker[tid] = w.worker_id

        if not self.queue.all_done:
            self.dispatch_idle()

    def handle_join(self, addr):
        worker, is_new = self.registry.register(addr)
        flags = FLAG_NO_MORE_TASKS if self.queue.all_done else 0
        self.send(JOIN_ACK, worker, flags=flags)
        if self.queue.all_done:
            return
        if worker.current_task is None:
            self.dispatch_idle()
        elif not is_new:
            self.resend_dispatch(worker)

    def handle_heartbeat(self, pkt, addr):
        worker = self.registry.get(pkt.worker_id, addr)
        if worker is None:
            return
        self.registry.touch(worker)
        if self.queue.all_done:
            self.send(ACK_RESULT, worker, flags=FLAG_NO_MORE_TASKS)
        elif worker.current_task is None and self.queue.has_pending:
            self.dispatch_idle()

    def handle_result(self, pkt, addr):
        worker = self.registry.get(pkt.worker_id, addr)
        if worker is None or not self.queue.is_known(pkt.task_id):
            return
        self.registry.touch(worker)
        try:
            found, value, compute_us = unpack_result_timed(pkt.payload, pkt.flags)
        except Exception:
            self.malformed += 1
            return

        if (worker.current_task == pkt.task_id and worker.dispatch_time is not None
                and pkt.attempt == worker.current_attempt):
            total_s = time.time() - worker.dispatch_time
            compute_s = (compute_us / 1_000_000.0) if compute_us is not None else 0.0
            worker.update_rtt(total_s, compute_s)

        first_time = self.queue.mark_done(pkt.task_id)
        if first_time:
            correct = found and value == self.queue.tasks[pkt.task_id].secret
            if not correct:
                self.wrong_results += 1
            self.results[pkt.task_id] = (pkt.worker_id, pkt.attempt, found, value)
            self.results_file.write('%d,%d,%d,%d,%d,%d\n' % (
                pkt.task_id, pkt.worker_id, pkt.attempt, found, value, correct))
            if self.queue.all_done:
                self.completion_time = time.time()
        else:
            self.duplicates_dropped += 1

        if worker.current_task == pkt.task_id:
            worker.current_task = None
            worker.dispatch_time = None

        # always ack even duplicates so the worker stops resending
        done_now = self.queue.all_done
        self.send(ACK_RESULT, worker, pkt.task_id, pkt.attempt,
                  flags=FLAG_NO_MORE_TASKS if done_now else 0)
        if done_now:
            if not self.notified_done:
                self.notified_done = True
                self.notify_all_done(exclude_id=worker.worker_id)
        elif worker.current_task is None:
            self.dispatch_idle()
        elif not first_time and worker.current_task != pkt.task_id:
            self.resend_dispatch(worker)

    def handle(self, data, addr):
        try:
            pkt = unpack_packet(data)
        except ProtocolError:
            self.malformed += 1
            return
        self.log.log('RECV', pkt, addr)
        pkt = self.reassembler.feed(pkt)
        if pkt is None:
            return
        if pkt.msg_type == WORKER_JOIN:
            self.handle_join(addr)
        elif pkt.msg_type == HEARTBEAT:
            self.handle_heartbeat(pkt, addr)
        elif pkt.msg_type == TASK_RESULT:
            self.handle_result(pkt, addr)

    def run(self, idle_timeout):
        print('Server ready on port %d, %d tasks' % (self.sock.getsockname()[1],
                                                     len(self.queue.tasks)), flush=True)
        self.sock.settimeout(0.05)
        last_activity = time.time()
        last_check = last_activity
        done_at = None
        ok = True
        while True:
            try:
                data, addr = self.sock.recvfrom(2048)
                last_activity = time.time()
                self.handle(data, addr)
            except socket.timeout:
                pass
            except ConnectionResetError:
                pass

            now = time.time()
            if not self.queue.all_done and now - last_check >= 0.05:
                self.check_timeouts()
                last_check = now

            if self.queue.all_done:
                if done_at is None:
                    done_at = now
                elif now - done_at > LINGER_SECONDS:
                    break
            elif now - last_activity > idle_timeout:
                print('Idle for %.0f s with tasks unfinished, stopping.' % idle_timeout)
                ok = False
                break
        self.summary()
        self.write_metrics()
        self.close()
        return ok

    def summary(self):
        total = None
        if self.first_dispatch_time and self.completion_time:
            total = self.completion_time - self.first_dispatch_time
        print('--- server summary ---')
        print('tasks completed:           %d / %d' % (len(self.queue.done), len(self.queue.tasks)))
        print('reassigned tasks:          %d' % self.reassigned)
        print('wrong results:             %d' % self.wrong_results)
        print('duplicate results dropped: %d' % self.duplicates_dropped)
        print('malformed packets:         %d' % self.malformed)
        print('workers joined:            %d' % len(self.registry.workers))
        if total is not None:
            print('total completion time:     %.3f s' % total)

    def write_metrics(self):
        if not self.metrics_path:
            return
        total_ms = 0.0
        if self.first_dispatch_time and self.completion_time:
            total_ms = (self.completion_time - self.first_dispatch_time) * 1000.0
        with open(self.metrics_path, 'w') as f:
            f.write('total_completion_time_ms,reassigned_task_count,duplicate_results_dropped,'
                    'tasks_completed,wrong_results,malformed_packets,workers_joined\n')
            f.write('%.3f,%d,%d,%d,%d,%d,%d\n' % (
                total_ms, self.reassigned, self.duplicates_dropped,
                len(self.queue.done), self.wrong_results, self.malformed,
                len(self.registry.workers)))

    def close(self):
        self.log.close()
        self.results_file.close()
        self.sock.close()


def main():
    ap = argparse.ArgumentParser(description='RJDAP server (Command Hub)')
    ap.add_argument('--host', default='0.0.0.0')
    ap.add_argument('--port', type=int, default=12000)
    ap.add_argument('--tasks', type=int, default=1000)
    ap.add_argument('--range', type=int, default=2000, help='numbers searched per task')
    ap.add_argument('--seed', type=int, default=1)
    ap.add_argument('--log', default='logs/server.csv')
    ap.add_argument('--results', default='logs/results.csv')
    ap.add_argument('--metrics', default='')
    ap.add_argument('--timeout', type=float, default=0.5)
    ap.add_argument('--min-timeout', type=float, default=0.2)
    ap.add_argument('--hb-timeout', type=float, default=2.5)
    ap.add_argument('--idle-timeout', type=float, default=30.0)
    args = ap.parse_args()
    server = Server(args.host, args.port, args.tasks, args.range, args.seed,
                    args.log, args.results, args.timeout, args.min_timeout,
                    args.hb_timeout, args.metrics or None)
    raise SystemExit(0 if server.run(args.idle_timeout) else 1)


if __name__ == '__main__':
    main()