import argparse
import csv
import glob
import os
import statistics
import subprocess
import sys
import time

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if ROOT not in sys.path:
    sys.path.insert(0, ROOT)

from tests.test_results import check

SCENARIOS = ['baseline', 'worker_crash', 'severe_loss', 'delayed_acks']

CLUMSY_HINTS = {
    'baseline': 'Clumsy: OFF (no loss or delay).',
    'worker_crash': 'Clumsy: OFF (worker 1 will be killed automatically).',
    'severe_loss': 'Clumsy: filter "udp and (udp.DstPort == {port} or udp.SrcPort == {port})", Drop = 10% (Inbound & Outbound).',
    'delayed_acks': 'Clumsy: filter "udp and udp.SrcPort == {port}", Lag = 150ms (Outbound).',
}


def count_lines(path):
    if not os.path.exists(path):
        return 0
    with open(path) as f:
        return sum(1 for _ in f)


def read_single_row(path):
    with open(path, newline='') as f:
        rows = list(csv.DictReader(f))
    return rows[0] if rows else {}


def run_once(scenario, run_idx, seed, args):
    run_dir = os.path.join(ROOT, args.out, scenario, 'run_%d_seed_%d' % (run_idx, seed))
    os.makedirs(run_dir, exist_ok=True)
    server_log = os.path.join(run_dir, 'server.csv')
    results_csv = os.path.join(run_dir, 'results.csv')
    metrics_csv = os.path.join(run_dir, 'server_metrics.csv')

    procs = []
    passed = False
    try:
        server = subprocess.Popen([
            sys.executable, '-m', 'server.server',
            '--port', str(args.port),
            '--tasks', str(args.tasks),
            '--seed', str(seed),
            '--log', server_log,
            '--results', results_csv,
            '--metrics', metrics_csv,
        ], cwd=ROOT)
        procs.append(server)
        time.sleep(0.4)

        workers = []
        for i in range(1, args.workers + 1):
            wlog = os.path.join(run_dir, 'worker_%d.csv' % i)
            wstats = os.path.join(run_dir, 'stats_worker_%d.csv' % i)
            w = subprocess.Popen([
                sys.executable, '-m', 'worker.client',
                '--server', 'localhost',
                '--port', str(args.port),
                '--log', wlog,
                '--stats', wstats,
            ], cwd=ROOT)
            workers.append(w)
        procs.extend(workers)

        if scenario == 'worker_crash':
            # wait until some tasks are done then hard kill worker 1
            deadline = time.time() + 10.0
            target_done = max(20, args.tasks // 10)
            while time.time() < deadline and server.poll() is None:
                if count_lines(results_csv) > target_done:
                    break
                time.sleep(0.02)
            if workers[0].poll() is None:
                print('Killing worker 1 now...', flush=True)
                workers[0].kill()

        server.wait(timeout=args.time_limit)
        for i, w in enumerate(workers):
            if scenario == 'worker_crash' and i == 0:
                continue
            try:
                w.wait(timeout=15)
            except subprocess.TimeoutExpired:
                w.kill()

        allow_reassigned = (scenario != 'baseline')
        problems, _ = check(run_dir, args.tasks, allow_reassigned=allow_reassigned)
        passed = (len(problems) == 0 and server.returncode == 0)
        if problems:
            print('Run %d FAIL:' % run_idx)
            for p in problems:
                print('  - ' + p)
    except subprocess.TimeoutExpired:
        print('Run %d FAIL: timed out' % run_idx)
    finally:
        for p in procs:
            if p.poll() is None:
                p.kill()

    m = read_single_row(metrics_csv) if os.path.exists(metrics_csv) else {}
    idle_vals = []
    for path in sorted(glob.glob(os.path.join(run_dir, 'stats_worker_*.csv'))):
        row = read_single_row(path)
        if 'idle_time_ms' in row:
            idle_vals.append(float(row['idle_time_ms']))
    mean_idle_ms = statistics.mean(idle_vals) if idle_vals else 0.0

    return {
        'run': run_idx,
        'seed': seed,
        'total_completion_time_ms': float(m.get('total_completion_time_ms', 0.0)),
        'reassigned_task_count': int(m.get('reassigned_task_count', 0)),
        'duplicate_results_dropped': int(m.get('duplicate_results_dropped', 0)),
        'worker_idle_time_ms': round(mean_idle_ms, 3),
        'passed': 1 if passed else 0,
    }


def write_scenario_runs(scenario, rows, out_dir):
    path = os.path.join(ROOT, out_dir, scenario, 'runs.csv')
    os.makedirs(os.path.dirname(path), exist_ok=True)
    fields = ['run', 'seed', 'total_completion_time_ms', 'reassigned_task_count',
              'duplicate_results_dropped', 'worker_idle_time_ms', 'passed']
    with open(path, 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)


def summarize(scenario, rows):
    metrics = ['total_completion_time_ms', 'reassigned_task_count',
               'duplicate_results_dropped', 'worker_idle_time_ms']
    summary = []
    for name in metrics:
        vals = [r[name] for r in rows]
        summary.append({
            'scenario': scenario,
            'metric': name,
            'min': round(min(vals), 3),
            'median': round(statistics.median(vals), 3),
            'max': round(max(vals), 3),
        })
    return summary


def update_summary_csv(all_summary, out_dir):
    path = os.path.join(ROOT, out_dir, 'summary.csv')
    os.makedirs(os.path.dirname(path), exist_ok=True)
    # keep previous scenarios if running one scenario at a time
    existing = []
    new_scenarios = {r['scenario'] for r in all_summary}
    if os.path.exists(path):
        with open(path, newline='') as f:
            for row in csv.DictReader(f):
                if row['scenario'] not in new_scenarios:
                    existing.append(row)
    rows = existing + all_summary
    with open(path, 'w', newline='') as f:
        w = csv.DictWriter(f, fieldnames=['scenario', 'metric', 'min', 'median', 'max'])
        w.writeheader()
        w.writerows(rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument('--scenario', choices=SCENARIOS + ['all'], default='all')
    ap.add_argument('--runs', type=int, default=5)
    ap.add_argument('--seed-start', type=int, default=1)
    ap.add_argument('--workers', type=int, default=4)
    ap.add_argument('--tasks', type=int, default=1000)
    ap.add_argument('--port', type=int, default=12000)
    ap.add_argument('--out', default='results')
    ap.add_argument('--time-limit', type=float, default=180.0)
    ap.add_argument('--pause', action='store_true',
                    help='pause between scenarios/runs so you can toggle Clumsy and Wireshark')
    args = ap.parse_args()

    todo = SCENARIOS if args.scenario == 'all' else [args.scenario]
    all_summary = []
    all_ok = True

    for sc in todo:
        print('\n=== Scenario: %s (%d runs) ===' % (sc, args.runs))
        print(CLUMSY_HINTS[sc].format(port=args.port))
        if args.pause:
            input('Set up Clumsy if needed, then press Enter to start...')
        rows = []
        for i in range(1, args.runs + 1):
            seed = args.seed_start + i - 1
            if args.pause and i <= 2:
                input('Start Wireshark capture (udp port %d) for %s run %d, then press Enter...'
                      % (args.port, sc, i))
            print('\n--- %s run %d/%d (seed=%d) ---' % (sc, i, args.runs, seed), flush=True)
            row = run_once(sc, i, seed, args)
            rows.append(row)
            if not row['passed']:
                all_ok = False
            print('Result: time=%.1fms reassigned=%d dup_dropped=%d idle=%.1fms pass=%d' % (
                row['total_completion_time_ms'], row['reassigned_task_count'],
                row['duplicate_results_dropped'], row['worker_idle_time_ms'], row['passed']))
            if args.pause and i <= 2:
                input('Stop & save Wireshark capture as captures/%s_run%d.pcap, then press Enter...'
                      % (sc, i))

        write_scenario_runs(sc, rows, args.out)
        sc_sum = summarize(sc, rows)
        all_summary.extend(sc_sum)
        print('\nSummary for %s (min / median / max):' % sc)
        for s in sc_sum:
            print('  %-28s %s / %s / %s' % (s['metric'], s['min'], s['median'], s['max']))

    update_summary_csv(all_summary, args.out)
    print('\nSaved summary to %s/summary.csv' % args.out)
    raise SystemExit(0 if all_ok else 1)


if __name__ == '__main__':
    main()
