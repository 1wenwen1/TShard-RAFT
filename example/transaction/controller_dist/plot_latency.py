import argparse
import os
import re
import statistics
from glob import glob

import matplotlib.pyplot as plt

BASE_DIR = '/home/xiaoqing_wen/braft/example/transaction'
DEFAULT_RUNTIME_DIR = f'{BASE_DIR}/runtime'
DEFAULT_OUTPUT_DIR = f'{BASE_DIR}/runtime_stats'


def extract_latency_entries(file_path, warmup_count=50):
    latency_pattern = re.compile(r'Latency=(\d+)us')
    entries = []

    if not os.path.exists(file_path):
        print(f'日志文件不存在: {file_path}')
        return entries
        
    with open(file_path, 'r', encoding='utf-8') as f:
        for line in f:
            if 'E2E-Latency' not in line:
                continue

            m = latency_pattern.search(line)
            if not m:
                continue

            latency_us = int(m.group(1))
            tx_type = 'cross' if 'E2E-Latency cross' in line else 'intra'
            entries.append({'type': tx_type, 'latency': latency_us})
    
    # 边界保护：如果当前日志完全没有提取到有效数据，直接返回
    if not entries:
        return entries
        
    # 预热期过滤：系统启动时的 TCP 建连、Raft 探测等延迟极高，强行丢弃前 `warmup_count` 条稳态前的数据
    if len(entries) > warmup_count:
        entries = entries[warmup_count:]
    else:
        return []
        
    # 根据箱形图 IQR (四分位距) 再次排除稳态中的极值离群点
    _lats = sorted(e['latency'] for e in entries)
    n = len(_lats)
    
    # 边界保护：如果数据量太少，直接返回原数据
    if n < 4:
        return entries
        
    q1 = _lats[n//4]
    q3 = _lats[n*3//4]
    iqr = q3 - q1
    upper_bound = q3 + 3.5 * iqr

    filtered_entries = [e for e in entries if e['latency'] <= upper_bound]
    if len(entries) > len(filtered_entries):
        filtered_count = len(entries) - len(filtered_entries)
        percentage = (filtered_count / len(entries)) * 100
        print(f"[{os.path.basename(file_path)}] 过滤掉 {filtered_count}个超过 {upper_bound:.0f}us 的稳态极值离群点 (占{percentage:.1f}%)")
    return filtered_entries


def pctl(data, q):
    if not data:
        return 0
    s = sorted(data)
    idx = int((len(s) - 1) * q)
    return s[idx]


def summarize(label, data):
    if not data:
        print(f'==> {label}: n=0 (无数据)')
        return None

    mean_v = statistics.mean(data)
    p50_v = statistics.median(data)
    p90_v = pctl(data, 0.90)
    print(f'==> {label}: n={len(data)}, Mean={mean_v:.0f}us, P50={p50_v:.0f}us, P90={p90_v:.0f}us')
    return {'mean': mean_v, 'p50': p50_v, 'p90': p90_v}


def discover_shards(runtime_dir):
    shards = set()
    patterns = [
        os.path.join(runtime_dir, 'Shard*_node*'),
        os.path.join(runtime_dir, 'Shard*_merged'),
    ]
    shard_re = re.compile(r'Shard(\d+)')

    for p in patterns:
        for path in glob(p):
            name = os.path.basename(path)
            m = shard_re.search(name)
            if m:
                shards.add(int(m.group(1)))

    return sorted(shards)


def discover_node_ids(runtime_dir, shard_id):
    node_ids = []
    pat = os.path.join(runtime_dir, f'Shard{shard_id}_node*')
    node_re = re.compile(rf'Shard{shard_id}_node(\d+)')
    for path in glob(pat):
        m = node_re.search(os.path.basename(path))
        if m:
            node_ids.append(int(m.group(1)))
    return sorted(set(node_ids))


def get_node_log_path(runtime_dir, shard_id, node_id):
    e2e_path = os.path.join(runtime_dir, f'Shard{shard_id}_node{node_id}', 'server_e2e.log')
    if os.path.exists(e2e_path):
        return e2e_path
    return os.path.join(runtime_dir, f'Shard{shard_id}_node{node_id}', 'server.log')


def get_merged_log_path(runtime_dir, shard_id):
    return os.path.join(runtime_dir, f'Shard{shard_id}_merged', 'server.log')


def plot_shard(runtime_dir, output_dir, shard_id, max_points=10000, warmup_count=50):
    shard_name = f'Shard{shard_id}'
    print('========================================================')
    print(f'正在解析 {shard_name} (自动发现节点并按类型着色)...')

    type_colors = {
        'intra': '#1f77b4',
        'cross': '#d62728',
    }
    marker_cycle = ['o', 'x', '^', 's', 'd', '+', 'v', '<', '>']

    node_ids = discover_node_ids(runtime_dir, shard_id)

    node_intra = {}
    node_cross = {}
    all_intra = []
    all_cross = []

    if node_ids:
        for idx, node_id in enumerate(node_ids):
            file_path = get_node_log_path(runtime_dir, shard_id, node_id)
            entries = extract_latency_entries(file_path, warmup_count)
            print(f'  - Node{node_id}: {file_path} -> 稳态留存 {len(entries)} 条')

            intra_x, intra_y = [], []
            cross_x, cross_y = [], []
            for seq, item in enumerate(entries):
                if item['type'] == 'intra':
                    intra_x.append(seq)
                    intra_y.append(item['latency'])
                    all_intra.append(item['latency'])
                else:
                    cross_x.append(seq)
                    cross_y.append(item['latency'])
                    all_cross.append(item['latency'])

            marker = marker_cycle[idx % len(marker_cycle)]
            node_intra[node_id] = {'x': intra_x, 'y': intra_y, 'marker': marker}
            node_cross[node_id] = {'x': cross_x, 'y': cross_y, 'marker': marker}
    else:
        merged_log = get_merged_log_path(runtime_dir, shard_id)
        entries = extract_latency_entries(merged_log, warmup_count)
        print(f'  - merged: {merged_log} -> 稳态留存 {len(entries)} 条')
        intra_x, intra_y = [], []
        cross_x, cross_y = [], []
        for seq, item in enumerate(entries):
            if item['type'] == 'intra':
                intra_x.append(seq)
                intra_y.append(item['latency'])
                all_intra.append(item['latency'])
            else:
                cross_x.append(seq)
                cross_y.append(item['latency'])
                all_cross.append(item['latency'])
        node_intra[-1] = {'x': intra_x, 'y': intra_y, 'marker': 'o'}
        node_cross[-1] = {'x': cross_x, 'y': cross_y, 'marker': 'x'}

    if not all_intra and not all_cross:
        print(f'未在 {shard_name} 提取到任何数据。\n')
        return False

    total_count = len(all_intra) + len(all_cross)
    print(f'==> {shard_name} 总稳态样本数: {total_count} (intra={len(all_intra)}, cross={len(all_cross)})')

    intra_stats = summarize('intra', all_intra)
    cross_stats = summarize('cross', all_cross)

    plt.figure(figsize=(14, 7))

    for node_id in sorted(node_intra.keys()):
        intra = node_intra[node_id]
        cross = node_cross[node_id]

        if intra['x']:
            sample_rate = max(1, len(intra['x']) // max_points)
            label = (
                f'Node{node_id} intra (n={len(intra["x"])}), sample 1/{sample_rate}'
                if node_id >= 0
                else f'merged intra (n={len(intra["x"])}), sample 1/{sample_rate}'
            )
            plt.scatter(
                intra['x'][::sample_rate],
                intra['y'][::sample_rate],
                alpha=0.35,
                s=8,
                color=type_colors['intra'],
                marker=intra['marker'],
                label=label,
            )

        if cross['x']:
            sample_rate = max(1, len(cross['x']) // max_points)
            label = (
                f'Node{node_id} cross (n={len(cross["x"])}), sample 1/{sample_rate}'
                if node_id >= 0
                else f'merged cross (n={len(cross["x"])}), sample 1/{sample_rate}'
            )
            plt.scatter(
                cross['x'][::sample_rate],
                cross['y'][::sample_rate],
                alpha=0.45,
                s=12,
                color=type_colors['cross'],
                marker=cross['marker'],
                label=label,
            )

    if intra_stats:
        plt.axhline(
            y=intra_stats['mean'],
            color='navy',
            linestyle='--',
            linewidth=1.4,
            label=f'intra Mean={intra_stats["mean"]:.0f}us',
        )
        plt.axhline(
            y=intra_stats['p50'],
            color='royalblue',
            linestyle='-',
            linewidth=1.4,
            label=f'intra P50={intra_stats["p50"]:.0f}us',
        )
        plt.axhline(
            y=intra_stats['p90'],
            color='deepskyblue',
            linestyle='-.',
            linewidth=1.4,
            label=f'intra P90={intra_stats["p90"]:.0f}us',
        )

    if cross_stats:
        plt.axhline(
            y=cross_stats['mean'],
            color='darkred',
            linestyle='--',
            linewidth=1.4,
            label=f'cross Mean={cross_stats["mean"]:.0f}us',
        )
        plt.axhline(
            y=cross_stats['p50'],
            color='firebrick',
            linestyle='-',
            linewidth=1.4,
            label=f'cross P50={cross_stats["p50"]:.0f}us',
        )
        plt.axhline(
            y=cross_stats['p90'],
            color='salmon',
            linestyle='-.',
            linewidth=1.4,
            label=f'cross P90={cross_stats["p90"]:.0f}us',
        )

    plt.title(f'Server 2PC E2E Latency by Node ({shard_name})', fontsize=16)
    plt.xlabel('Request Sequence per Node (Post-Warmup)', fontsize=12)
    plt.ylabel('End-to-End Latency (us)', fontsize=12)
    plt.legend(fontsize=9, ncol=2)
    plt.grid(True, linestyle=':', alpha=0.7)

    os.makedirs(output_dir, exist_ok=True)
    out_file = os.path.join(output_dir, f'server_latency_trend{shard_id}.png')
    plt.savefig(out_file, dpi=300, bbox_inches='tight')
    plt.close()
    print(f'{shard_name} 图像已成功渲染并保存为: {out_file}\n')
    return True


def parse_shards_arg(shards_arg):
    if not shards_arg:
        return None
    out = set()
    for token in shards_arg.split(','):
        token = token.strip()
        if not token:
            continue
        if '-' in token:
            a, b = token.split('-', 1)
            start = int(a)
            end = int(b)
            for s in range(start, end + 1):
                out.add(s)
        else:
            out.add(int(token))
    return sorted(out)


def main():
    parser = argparse.ArgumentParser(description='Plot E2E latency for transaction shards.')
    parser.add_argument('--runtime-dir', default=DEFAULT_RUNTIME_DIR, help='Runtime directory that stores shard logs.')
    parser.add_argument('--output-dir', default=DEFAULT_OUTPUT_DIR, help='Output directory for plots.')
    parser.add_argument('--shards', default='', help='Shard ids, e.g. "1,2,3" or "1-5". Auto-discover if empty.')
    parser.add_argument('--max-points', type=int, default=10000, help='Maximum points per series after sampling.')
    parser.add_argument('--warmup', type=int, default=50, help='Discard first N requests to bypass startup lag.')
    args = parser.parse_args()

    shards = parse_shards_arg(args.shards)
    if not shards:
        shards = discover_shards(args.runtime_dir)

    if not shards:
        print(f'未发现任何 shard 目录: {args.runtime_dir}')
        return

    ok_count = 0
    for shard_id in shards:
        if plot_shard(args.runtime_dir, args.output_dir, shard_id, max_points=args.max_points, warmup_count=args.warmup):
            ok_count += 1

    print('========================================================')
    print(f'绘图完成: 成功 {ok_count}/{len(shards)} 个 shard')
    print(f'输出目录: {args.output_dir}')


if __name__ == '__main__':
    main()