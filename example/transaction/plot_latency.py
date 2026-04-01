import os
import re
import statistics
from datetime import datetime
import matplotlib.pyplot as plt

BASE_DIR = '/home/xiaoqing_wen/braft/example/transaction'
RUNTIME_DIR = f'{BASE_DIR}/runtime'
OUTPUT_DIR = f'{BASE_DIR}/runtime_stats'

def extract_latencies_us(file_path):
    # 正则提取时间戳和延迟 (如 I20260401 02:15:23.324527 ... Latency=101443us)
    latency_pattern = re.compile(r'(\d{2}:\d{2}:\d{2}\.\d{6}).*Latency=(\d+)us')
    latencies = {
        'intra': {'time': [], 'val': []},
        'cross': {'time': [], 'val': []},
    }

    if not os.path.exists(file_path):
        return latencies

    with open(file_path, 'r', encoding='utf-8') as f:
        for line in f:
            if 'E2E-Latency' not in line:
                continue
            match = latency_pattern.search(line)
            if not match:
                continue
            
            time_str = match.group(1)
            try:
                # 转换时间戳为秒，便于计算时间轴
                dt = datetime.strptime(time_str, '%H:%M:%S.%f')
                t_sec = dt.hour * 3600 + dt.minute * 60 + dt.second + dt.microsecond / 1e6
            except:
                continue

            value = int(match.group(2))
            
            if 'E2E-Latency intra' in line or 'intra-commit' in line:
                latencies['intra']['time'].append(t_sec)
                latencies['intra']['val'].append(value)
            elif 'E2E-Latency cross' in line:
                latencies['cross']['time'].append(t_sec)
                latencies['cross']['val'].append(value)
            else:
                latencies['intra']['time'].append(t_sec)
                latencies['intra']['val'].append(value)
                
    return latencies

def get_node_log_path(shard_id, node_id):
    e2e_path = f'{RUNTIME_DIR}/Shard{shard_id}_node{node_id}/server_e2e.log'
    if os.path.exists(e2e_path):
        return e2e_path
    return f'{RUNTIME_DIR}/Shard{shard_id}_node{node_id}/server.log'

def pctl(data, q):
    if not data:
        return 0
    s = sorted(data)
    idx = int((len(s) - 1) * q)
    return s[idx]

def plot_shard(shard_id):
    shard_name = f'Shard{shard_id}'
    print('========================================================')
    print(f'正在解析 {shard_name} (合并本Shard内所有节点日志以防Leader切换)...')

    all_intra_t, all_intra_v = [], []
    all_cross_t, all_cross_v = [], []
    
    for node_id in range(3):
        file_path = get_node_log_path(shard_id, node_id)
        if not os.path.exists(file_path):
            continue
        latencies = extract_latencies_us(file_path)
        # 修正: 输出真正搜集到的条数，而不是 len(dict.keys())
        count = len(latencies['intra']['val']) + len(latencies['cross']['val'])
        print(f'  - Node{node_id}: {file_path} -> 成功解析 {count} 条')
        
        all_intra_t.extend(latencies['intra']['time'])
        all_intra_v.extend(latencies['intra']['val'])
        all_cross_t.extend(latencies['cross']['time'])
        all_cross_v.extend(latencies['cross']['val'])

    if not all_intra_v and not all_cross_v:
        print(f'未在 {shard_name} 提取到任何数据。\n')
        return

    # 寻找最小时间并归一化对齐（X轴从0秒开始）
    min_time = float('inf')
    if all_intra_t: min_time = min(min_time, min(all_intra_t))
    if all_cross_t: min_time = min(min_time, min(all_cross_t))
    
    all_intra_t = [t - min_time for t in all_intra_t]
    all_cross_t = [t - min_time for t in all_cross_t]

    all_latencies = all_intra_v + all_cross_v
    mean_lat = statistics.mean(all_latencies)
    median_lat = statistics.median(all_latencies)
    p99_lat = pctl(all_latencies, 0.99)

    print(f'==> {shard_name} 总样本数: {len(all_latencies)} (intra={len(all_intra_v)}, cross={len(all_cross_v)})')
    print(f'==> {shard_name} Mean={mean_lat:.0f}us, P50={median_lat:.0f}us, P99={p99_lat:.0f}us')

    plt.figure(figsize=(14, 7))

    # 用绝对时间轴作为X轴进行投点，拒绝纯数量带来的"中断"错觉
    if all_intra_v:
        plt.scatter(
            all_intra_t, all_intra_v, alpha=0.35, s=4, color='blue',
            label=f'intra (n={len(all_intra_v)})',
        )

    if all_cross_v:
        plt.scatter(
            all_cross_t, all_cross_v, alpha=0.35, s=4, color='red',
            label=f'cross (n={len(all_cross_v)})',
        )

    plt.axhline(y=mean_lat, color='black', linestyle='--', linewidth=1.8, label=f'Shard Mean = {mean_lat:.0f} us')
    plt.axhline(y=median_lat, color='gray', linestyle='-', linewidth=1.8, label=f'Shard P50 = {median_lat:.0f} us')
    plt.axhline(y=p99_lat, color='darkorange', linestyle='-.', linewidth=1.8, label=f'Shard P99 = {p99_lat:.0f} us')

    plt.title(f'Server 2PC E2E Latency Timeline ({shard_name})', fontsize=16)
    plt.xlabel('Experiment Process Time (Seconds)', fontsize=12) # X轴变为真实时间进度
    plt.ylabel('End-to-End Latency (us)', fontsize=12)
    plt.legend()
    plt.grid(True, linestyle=':', alpha=0.7)

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    out_file = f'{OUTPUT_DIR}/server_latency_timeline_{shard_id}.png'
    plt.savefig(out_file, dpi=300, bbox_inches='tight')
    plt.close()
    print(f'{shard_name} 图像已成功渲染并保存为: {out_file}\n')

if __name__ == '__main__':
    # 从 1 到 3，遍历 Shard
    for shard_id in range(1, 4):
        plot_shard(shard_id)