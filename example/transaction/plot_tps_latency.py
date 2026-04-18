import pandas as pd
import matplotlib.pyplot as plt
import os

csv_file = "/home/xiaoqing_wen/braft/example/transaction/runtime_stats/experiment_results.csv"
if not os.path.exists(csv_file):
    print("No CSV found at", csv_file)
    exit(1)

df = pd.read_csv(csv_file)
if df.empty:
    print("CSV is empty.")
    exit(1)

plt.figure(figsize=(10, 6))

colors = ['olivedrab', 'coral', 'darkslateblue', 'darkkhaki']
idx = 0

for shard_size, group in df.groupby("Shards"):
    # Sort by Target_QPS to order the line correctly
    group = group.sort_values(by="Target_QPS")
    # TEEShard Nodes = Shards * 3 (assumed Replicas=3)
    nodes = shard_size * 3
    
    # x axis represents MAX Throughput in KTPS
    x = group["Real_TPS"] / 1000.0
    
    # y axis represents Latency in ms
    y = group["P90_Latency_ms"]
    
    plt.plot(x, y, marker='x', linestyle='-', linewidth=2, 
             color=colors[idx % len(colors)],
             label=f'TEESHARD\n{nodes} Nodes')
    idx += 1

plt.yscale('log')
plt.xlabel("MAX throughput (KTPS)", fontsize=14, fontweight='bold')
plt.ylabel("Latency (ms)", fontsize=14, fontweight='bold')
plt.grid(True, which="both", ls="-", color='0.85')
plt.legend(loc='upper right', ncol=1, fontsize=10, frameon=True)

out_png = "/home/xiaoqing_wen/braft/example/transaction/runtime_stats/latency_vs_throughput.png"
plt.savefig(out_png, dpi=300, bbox_inches='tight')
print(f"Latency vs. Throughput graph saved to {out_png}")

print("=========================================")
print("Summary Table:")
print(df.to_string(index=False))
print("=========================================")
