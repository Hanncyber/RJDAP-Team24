import time


class WorkerInfo:
    def __init__(self, worker_id, addr):
        self.worker_id = worker_id
        self.addr = addr                 # (ip, port) the worker sends from
        self.last_seen = time.time()
        self.alive = True
        self.current_task = None         # task_id in progress, or None
        self.current_attempt = 0
        self.dispatch_time = None
        self.timeouts = 0
        self.srtt = None
        self.rttdev = None
        self.compute_est = None

    def update_rtt(self, total_s, compute_s):
        net_rtt = max(0.001, total_s - compute_s)
        if self.srtt is None:
            self.srtt = net_rtt
            self.rttdev = net_rtt / 2.0
            self.compute_est = compute_s
        else:
            self.rttdev = 0.75 * self.rttdev + 0.25 * abs(self.srtt - net_rtt)
            self.srtt = 0.875 * self.srtt + 0.125 * net_rtt
            self.compute_est = 0.75 * self.compute_est + 0.25 * compute_s

    def task_timeout(self, base_timeout, min_timeout=0.2, max_timeout=5.0):
        if self.srtt is None:
            return base_timeout
        rto = self.srtt + 4.0 * self.rttdev + self.compute_est
        return max(min_timeout, min(rto, max_timeout))


class WorkerRegistry:
    def __init__(self):
        self.workers = {}      # worker_id -> WorkerInfo
        self._by_addr = {}     # addr -> worker_id
        self._next_id = 1

    def register(self, addr):
        if addr in self._by_addr:
            worker = self.workers[self._by_addr[addr]]
            self.touch(worker)
            return worker, False
        worker = WorkerInfo(self._next_id, addr)
        self._next_id += 1
        self.workers[worker.worker_id] = worker
        self._by_addr[addr] = worker.worker_id
        return worker, True

    def get(self, worker_id, addr):
        worker = self.workers.get(worker_id)
        if worker is None or worker.addr != addr:
            return None
        return worker

    def touch(self, worker):
        worker.last_seen = time.time()
        worker.alive = True
        worker.timeouts = 0

    def idle_workers(self):
        return [w for w in self.workers.values() if w.alive and w.current_task is None]

    def alive_count(self):
        return sum(1 for w in self.workers.values() if w.alive)

    def check_dead(self, now, hb_timeout):
        dead = []
        for w in self.workers.values():
            if w.alive and now - w.last_seen > hb_timeout:
                w.alive = False
                dead.append(w)
        return dead