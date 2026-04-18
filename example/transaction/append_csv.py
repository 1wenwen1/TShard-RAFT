import sys
import os
import glob
import re
import argparse
from datetime import datetime

parser = argparse.ArgumentParser()
parser.add_argument('--shards', type=int)
parser.add_argument('--reps', type=int)
parser.add_argument('--duration', type=int)
parser.add_argument('--batch', type=int)
parser.add_argument('--qps', type=int)
parser.add_argument('--ec', type=str)
args = parser.parse_args()

qps = args.qps
shards = args.shards

log_dir = f"runtime"
log_files = glob.glob(os.path.join(log_dir, '*/server*_e2e.log')) + glob.glob(os.path.join(log_dir, '*/server.log'))

latency_us_list = []

mempool_intra = []
cons1_intra = []

coord_rpc = []
prep_mem = []
prep_cons = []
commit_rpc = []
com_mem = []
com_cons = []

first_time = None
last_time = None

latency_pattern_intra = re.compile(r'E2E-Latency intra .*? Latency=(\d+)us Mempool_Wait=(\d+)us Consensus1=(\d+)us')
latency_pattern_cross = re.compile(r'E2E-Latency cross-commit .*? Latency=(\d+)us Coord_RPC=(\d+)us Prep_Mem=(\d+)us Prep_Cons=(\d+)us Commit_RPC=(\d+)us Com_Mem=(\d+)us Com_Cons=(\d+)us')

for log_file in log_files:
    with open(log_file, 'r') as f:
        for line in f:
            if 'E2E-Latency' in line:
                parts = line.split()
                if len(parts) > 2:
                    time_str = parts[0] + ' ' + parts[1]
                    try:
                        dt = datetime.strptime(time_str[1:], '%Y%m%d %H:%M:%S.%f')
                        
                        if first_time is None or dt < first_time:
                            first_time = dt
                        if last_time is None or dt > last_time:
                            last_time = dt
                    except:
                        pass
                
                m1 = latency_pattern_intra.search(line)
                if m1:
                    latency_us_list.append(int(m1.group(1)))
                    mempool_intra.append(int(m1.group(2)))
                    cons1_intra.append(int(m1.group(3)))
                
                m2 = latency_pattern_cross.search(line)
                if m2:
                    latency_us_list.append(int(m2.group(1)))
                    coord_rpc.append(int(m2.group(2)))
                    prep_mem.append(int(m2.group(3)))
                    prep_cons.append(int(m2.group(4)))
                    commit_rpc.append(int(m2.group(5)))
                    com_mem.append(int(m2.group(6)))
                    com_cons.append(int(m2.group(7)))

num_txs = len(latency_us_list)
p90_lat = 0
if num_txs > 0:
    latency_us_list.sort()
    idx = int(num_txs * 0.90)
    p90_lat = latency_us_list[idx] / 1000.0  # ms
    
real_tps = 0
if num_txs > 0 and first_time and last_time:
    delta_s = (last_time - first_time).total_seconds()
    if delta_s > 0:
        real_tps = num_txs / delta_s

def avg(lst):
    return sum(lst)/len(lst)/1000.0 if lst else 0

result_line = f"{qps},{shards},{real_tps:.2f},{p90_lat:.2f},{avg(mempool_intra):.2f},{avg(cons1_intra):.2f},{avg(coord_rpc):.2f},{avg(prep_mem):.2f},{avg(prep_cons):.2f},{avg(commit_rpc):.2f},{avg(com_mem):.2f},{avg(com_cons):.2f}\n"

with open("/home/xiaoqing_wen/braft/example/transaction/runtime_stats/experiment_results.csv", "a") as f:
    f.write(result_line)

print(result_line.strip())
