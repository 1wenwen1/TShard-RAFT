import os
import re
import statistics
import matplotlib.pyplot as plt

BASE_DIR = '/home/xiaoqing_wen/braft/example/transaction'
RUNTIME_DIR = f'{BASE_DIR}/runtime'
OUTPUT_DIR = f'{BASE_DIR}/runtime_stats'


def extract_latencies_us(file_path):
    latency_pattern = re.compile(r'Latency=(\d+)us')
    latencies = {
        'intra': [],
        'cross': [],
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
            value = int(match.group(1))
            if 'E2E-Latency intra' in line or 'intra-commit' in line:
                latencies['intra'].append(value)
            elif 'E2E-Latency cross' in line:
                latencies['cross'].append(value)
            else:
                latencies['intra'].append(value)
    return latencies


def get_node_log_path(shard_id, node_id):
    if node_id == 0:
        return f'{RUNTIME_DIR}/Shard{shard_id}_node0/server.log'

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


def plot_shard_by_nodes(shard_id, selected_node=None):
    shard_name = f'Shard{shard_id}'
    if selected_node is None:
        print('========================================================')
        print(f'正在解析 {shard_name}（同图按节点分色）...')
    else:
        print('========================================================')
        print(f'正在解析 {shard_name} Node{selected_node}（单节点绘图）...')

    node_colors = {
        0: '#1f77b4',
        1: '#2ca02c',
        2: '#d62728',
    }

    node_latencies = {}
    for node_id in range(3):
        if selected_node is not None and node_id != selected_node:
            continue
        file_path = get_node_log_path(shard_id, node_id)
        latencies = extract_latencies_us(file_path)
        node_latencies[node_id] = latencies
        print(f'  - Node{node_id}: {file_path} -> {len(latencies)} 条')

    all_intra = []
    all_cross = []
    for arr in node_latencies.values():
        all_intra.extend(arr['intra'])
        all_cross.extend(arr['cross'])

    all_latencies = all_intra + all_cross
    if not all_latencies:
        print(f'未在 {shard_name} 提取到任何数据。\n')
        return

    mean_lat = statistics.mean(all_latencies)
    median_lat = statistics.median(all_latencies)
    p99_lat = pctl(all_latencies, 0.99)

    print(f'==> {shard_name} 总样本数: {len(all_latencies)} (intra={len(all_intra)}, cross={len(all_cross)})')
    print(f'==> {shard_name} Mean={mean_lat:.0f}us, P50={median_lat:.0f}us, P99={p99_lat:.0f}us')

    plt.figure(figsize=(14, 7))

    if all_intra:
        x_intra = range(len(all_intra))
        sample_rate = max(1, len(all_intra) // 10000)
        plt.scatter(
            list(x_intra)[::sample_rate],
            all_intra[::sample_rate],
            alpha=0.35,
            s=4,
            color='blue',
            label=f'intra (n={len(all_intra)}, sample 1/{sample_rate})',
        )

    if all_cross:
        x_cross = range(len(all_cross))
        sample_rate = max(1, len(all_cross) // 10000)
        plt.scatter(
            list(x_cross)[::sample_rate],
            all_cross[::sample_rate],
            alpha=0.35,
            s=4,
            color='red',
            label=f'cross (n={len(all_cross)}, sample 1/{sample_rate})',
        )

    plt.axhline(y=mean_lat, color='black', linestyle='--', linewidth=1.8, label=f'Shard Mean = {mean_lat:.0f} us')
    plt.axhline(y=median_lat, color='gray', linestyle='-', linewidth=1.8, label=f'Shard P50 = {median_lat:.0f} us')
    plt.axhline(y=p99_lat, color='darkorange', linestyle='-.', linewidth=1.8, label=f'Shard P99 = {p99_lat:.0f} us')

    plt.title(f'Server 2PC E2E Latency by Node ({shard_name})', fontsize=16)
    plt.xlabel('Request Sequence per Node', fontsize=12)
    plt.ylabel('End-to-End Latency (us)', fontsize=12)
    plt.legend()
    plt.grid(True, linestyle=':', alpha=0.7)

    os.makedirs(OUTPUT_DIR, exist_ok=True)
    out_file = f'{OUTPUT_DIR}/server_latency_trend{shard_id}.png' if selected_node is None else f'{OUTPUT_DIR}/server_latency_trend{shard_id}_node{selected_node}.png'
    plt.savefig(out_file, dpi=300, bbox_inches='tight')
    plt.close()
    print(f'{shard_name} 图像已成功渲染并保存为: {out_file}\n')


if __name__ == '__main__':
    # 默认：每个 shard 只画一个节点（Node0）
    for shard_id in range(1, 4):
        plot_shard_by_nodes(shard_id, selected_node=0)

    # 如果需要分别绘制每个节点，解除下面注释：
    for shard_id in range(1, 4):
        for node_id in range(3):
            plot_shard_by_nodes(shard_id, selected_node=node_id)
