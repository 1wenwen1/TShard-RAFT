#!/usr/bin/env python3
import re
import sys
import os
import matplotlib.pyplot as plt
from datetime import datetime

# Default log path relative to this script
DEFAULT_LOG = os.path.join(os.path.dirname(__file__), 'runtime', 'Shard1_node0', 'server.log')

RE_PACK = re.compile(r'\[BLOCK-PACK\].*pack_end_us=(?P<pe>\d+).*pack_us=(?P<pu>\d+)')
RE_SERIAL = re.compile(r'\[BLOCK-SERIALIZE\].*serialize_us=(?P<su>\d+)')
RE_E2E = re.compile(r'\[E2E-Latency(?:-Sample)?\].*TxId=(?P<txid>\S+).*Latency(?:=|_us)?(?P<lat>\d+)us')
RE_PROCESS_BLOCK = re.compile(r'\[PROCESS-BLOCK\].*block_commit_us=(?P<block_commit>\d+).*total_us=(?P<total>\d+).*prepare_us=(?P<prepare>\d+).*commit_us=(?P<commit>\d+).*abort_us=(?P<abort>\d+).*txs_us=(?P<txs>\d+).*tx_count=(?P<tx_count>\d+)')
RE_PROCESS_PREPARES = re.compile(r'\[PROCESS-PREPARES\].*height=(?P<height>\d+).*start_us=(?P<start>\d+).*end_us=(?P<end>\d+).*dur_us=(?P<dur>\d+).*count=(?P<count>\d+)')
RE_PROCESS_COMMITS = re.compile(r'\[PROCESS-COMMITS\].*height=(?P<height>\d+).*start_us=(?P<start>\d+).*end_us=(?P<end>\d+).*dur_us=(?P<dur>\d+).*count=(?P<count>\d+)')
RE_PROCESS_ABORTS = re.compile(r'\[PROCESS-ABORTS\].*height=(?P<height>\d+).*start_us=(?P<start>\d+).*end_us=(?P<end>\d+).*dur_us=(?P<dur>\d+).*count=(?P<count>\d+)')
RE_TX_PROC = re.compile(r'\[TX-PROC\].*tx=(?P<txid>\S+).*proc_us=(?P<proc>\d+)')
RE_TX_QUEUE_WAIT = re.compile(r'\[TX-QUEUE-WAIT\].*TxId=(?P<txid>\S+).*queue_us=(?P<queue>\d+)')
RE_2PC = re.compile(r'\[(2PC-[A-Za-z0-9_-]+)\]')
RE_2PC_LATENCY = re.compile(r'\[(2PC-[A-Za-z0-9_-]+)\].*(?:latency_us|dur_us|proc_us|.*_us)=[ ]*(?P<lat>\d+)')
RE_GLOG_TIME = re.compile(r'^[IWEF]\d{8}\s+(?P<time>\d{2}:\d{2}:\d{2}\.\d+)')


def parse_ts(line):
    m = RE_GLOG_TIME.match(line)
    if not m:
        return None
    return datetime.strptime(m.group('time'), '%H:%M:%S.%f')


def parse_log(path):
    blocks = []
    e2e = []
    tx_proc = []
    tx_queue_wait = []
    process_prepares = []
    process_commits = []
    process_aborts = []
    twopc = {}

    with open(path, 'r', encoding='utf-8', errors='ignore') as f:
        for line in f:
            dt = parse_ts(line)
            if dt is None:
                continue
            m = RE_PACK.search(line)
            if m:
                blocks.append({'dt': dt, 'pack_us': int(m.group('pu')), 'serialize_us': None, 'total_us': None, 'prepare_us': None, 'commit_us': None, 'abort_us': None, 'txs_us': None, 'tx_count': None})
                continue
            m = RE_SERIAL.search(line)
            if m:
                if blocks and (dt - blocks[-1]['dt']).total_seconds() < 20:
                    blocks[-1]['serialize_us'] = int(m.group('su'))
                else:
                    blocks.append({'dt': dt, 'pack_us': None, 'serialize_us': int(m.group('su')), 'total_us': None, 'prepare_us': None, 'commit_us': None, 'abort_us': None, 'txs_us': None, 'tx_count': None})
                continue
            m = RE_PROCESS_BLOCK.search(line)
            if m:
                blocks.append({'dt': dt, 'pack_us': None, 'serialize_us': None, 'total_us': int(m.group('total')), 'prepare_us': int(m.group('prepare')), 'commit_us': int(m.group('commit')), 'abort_us': int(m.group('abort')), 'txs_us': int(m.group('txs')), 'tx_count': int(m.group('tx_count'))})
                continue
            m = RE_PROCESS_PREPARES.search(line)
            if m:
                process_prepares.append((dt, int(m.group('count')), int(m.group('dur'))))
                continue
            m = RE_PROCESS_COMMITS.search(line)
            if m:
                process_commits.append((dt, int(m.group('count')), int(m.group('dur'))))
                continue
            m = RE_PROCESS_ABORTS.search(line)
            if m:
                process_aborts.append((dt, int(m.group('count')), int(m.group('dur'))))
                continue
            m = RE_E2E.search(line)
            if m:
                e2e.append((dt, int(m.group('lat'))))
                continue
            m = RE_TX_PROC.search(line)
            if m:
                tx_proc.append((dt, int(m.group('proc'))))
                continue
            m = RE_TX_QUEUE_WAIT.search(line)
            if m:
                tx_queue_wait.append((dt, int(m.group('queue'))))
                continue
            m = RE_2PC.search(line)
            if m:
                name = m.group(1)
                twopc[name] = twopc.get(name, 0) + 1
                mlat = RE_2PC_LATENCY.search(line)
                if mlat:
                    twopc[name + '_lat'] = twopc.get(name + '_lat', 0) + int(mlat.group('lat'))
                continue

    return blocks, e2e, tx_proc, tx_queue_wait, process_prepares, process_commits, process_aborts, twopc


def summarize_counts(twopc):
    lines = []
    for k in sorted(twopc.keys()):
        lines.append(f"{k}: {twopc[k]}")
    return "\n".join(lines)


PLOT_DIR_NAME = 'plots'

def plot_block_phases(blocks, e2e, output_dir):
    n = min(len(blocks), len(e2e))
    if n == 0:
        print('No block/e2e samples to plot')
        return
    plot_dir = os.path.join(output_dir, PLOT_DIR_NAME)
    os.makedirs(plot_dir, exist_ok=True)

    idx = list(range(1, n + 1))
    pack = [(blocks[i].get('pack_us') or 0) for i in range(n)]
    serial = [(blocks[i].get('serialize_us') or 0) for i in range(n)]
    total = [(blocks[i].get('total_us') or 0) for i in range(n)]
    e2e_val = [e2e[i][1] for i in range(n)]
    proc = [max(0, e2e_val[i] - pack[i] - serial[i]) for i in range(n)]

    def save_one(data, label, filename, linestyle='-'):
        plt.figure(figsize=(12, 6))
        plt.plot(idx, data, label=label, linewidth=1, linestyle=linestyle)
        plt.xlabel('Sample index')
        plt.ylabel('Microseconds (us)')
        plt.title(label + ' (Shard1_node0)')
        plt.legend()
        plt.tight_layout()
        out = os.path.join(plot_dir, filename)
        plt.savefig(out)
        print('Wrote', out)
        plt.close()

    save_one(pack, 'pack_us', 'pack_us_shard1_node0.png')
    save_one(serial, 'serialize_us', 'serialize_us_shard1_node0.png')
    save_one(total, 'process_total_us', 'process_total_us_shard1_node0.png')
    save_one(proc, 'derived_proc_us', 'derived_proc_us_shard1_node0.png')
    save_one(e2e_val, 'e2e_us', 'e2e_us_shard1_node0.png', linestyle='--')


def plot_process_breakdown(blocks, output_dir):
    if not blocks:
        print('No process-block data to plot')
        return
    plot_dir = os.path.join(output_dir, PLOT_DIR_NAME)
    os.makedirs(plot_dir, exist_ok=True)
    idx = list(range(1, len(blocks) + 1))
    prepare = [b.get('prepare_us', 0) or 0 for b in blocks]
    commit = [b.get('commit_us', 0) or 0 for b in blocks]
    abort = [b.get('abort_us', 0) or 0 for b in blocks]
    txs = [b.get('txs_us', 0) or 0 for b in blocks]

    def save_one(data, label, filename):
        plt.figure(figsize=(12, 6))
        plt.plot(idx, data, label=label, linewidth=1)
        plt.xlabel('Block sample index')
        plt.ylabel('Microseconds (us)')
        plt.title(label + ' (Shard1_node0)')
        plt.legend()
        plt.tight_layout()
        out = os.path.join(plot_dir, filename)
        plt.savefig(out)
        print('Wrote', out)
        plt.close()

    save_one(prepare, 'prepare_us', 'process_prepare_us_shard1_node0.png')
    save_one(commit, 'commit_us', 'process_commit_us_shard1_node0.png')
    save_one(abort, 'abort_us', 'process_abort_us_shard1_node0.png')
    save_one(txs, 'txs_us', 'process_txs_us_shard1_node0.png')


def plot_process_phase_counts(prepares, commits, aborts, output_dir):
    if not (prepares or commits or aborts):
        print('No PROCESS-PREPARES/COMMITS/ABORTS data to plot')
        return

    plot_dir = os.path.join(output_dir, PLOT_DIR_NAME)
    os.makedirs(plot_dir, exist_ok=True)

    idx = list(range(1, max(len(prepares), len(commits), len(aborts)) + 1))
    p_counts = [x[1] for x in prepares] + [0] * (len(idx) - len(prepares))
    c_counts = [x[1] for x in commits] + [0] * (len(idx) - len(commits))
    a_counts = [x[1] for x in aborts] + [0] * (len(idx) - len(aborts))

    def save_one(counts, label, filename):
        plt.figure(figsize=(12, 6))
        plt.plot(idx, counts, label=label, linewidth=1)
        plt.xlabel('Process event sample index')
        plt.ylabel('Count')
        plt.title(label + ' (Shard1_node0)')
        plt.legend()
        plt.tight_layout()
        out = os.path.join(plot_dir, filename)
        plt.savefig(out)
        print('Wrote', out)
        plt.close()

    save_one(p_counts, 'PROCESS-PREPARES count', 'process_prepares_count_shard1_node0.png')
    save_one(c_counts, 'PROCESS-COMMITS count', 'process_commits_count_shard1_node0.png')
    save_one(a_counts, 'PROCESS-ABORTS count', 'process_aborts_count_shard1_node0.png')


def plot_tx_proc(tx_proc, output_dir):
    if not tx_proc:
        print('No TX-PROC data to plot')
        return

    idx = list(range(1, len(tx_proc) + 1))
    values = [x[1] for x in tx_proc]

    plt.figure(figsize=(12, 6))
    plt.plot(idx, values, label='tx_proc_us', linewidth=1)
    plt.xlabel('TX-PROC sample index')
    plt.ylabel('Microseconds (us)')
    plt.title('Per-tx processing latency (TX-PROC)')
    plt.legend()
    plt.tight_layout()
    out = os.path.join(output_dir, 'tx_proc_shard1_node0.png')
    plt.savefig(out)
    print('Wrote', out)
    plt.close()


def plot_tx_queue_wait(tx_queue_wait, output_dir):
    if not tx_queue_wait:
        print('No TX-QUEUE-WAIT data to plot')
        return

    idx = list(range(1, len(tx_queue_wait) + 1))
    values = [x[1] for x in tx_queue_wait]

    plt.figure(figsize=(12, 6))
    plt.plot(idx, values, label='tx_queue_wait_us', linewidth=1, color='tab:purple')
    plt.xlabel('TX-QUEUE-WAIT sample index')
    plt.ylabel('Microseconds (us)')
    plt.title('Per-tx queue wait latency (TX-QUEUE-WAIT)')
    plt.legend()
    plt.tight_layout()
    out = os.path.join(output_dir, 'tx_queue_wait_shard1_node0.png')
    plt.savefig(out)
    print('Wrote', out)
    plt.close()


def main():
    logpath = sys.argv[1] if len(sys.argv) > 1 else DEFAULT_LOG
    if not os.path.isfile(logpath):
        print(f'Log not found: {logpath}')
        sys.exit(2)

    blocks, e2e, tx_proc, tx_queue_wait, process_prepares, process_commits, process_aborts, twopc = parse_log(logpath)

    out_dir = os.path.dirname(logpath)

    plot_block_phases(blocks, e2e, out_dir)
    plot_tx_queue_wait(tx_queue_wait, out_dir)
    plot_process_breakdown(blocks, out_dir)
    plot_process_phase_counts(process_prepares, process_commits, process_aborts, out_dir)
    plot_tx_proc(tx_proc, out_dir)

    if twopc:
        summary = summarize_counts(twopc)
        with open(os.path.join(out_dir, 'twopc_summary_shard1_node0.txt'), 'w', encoding='utf-8') as f:
            f.write(summary + '\n')
        print('Wrote 2PC summary stats to', os.path.join(out_dir, 'twopc_summary_shard1_node0.txt'))


if __name__ == '__main__':
    main()
