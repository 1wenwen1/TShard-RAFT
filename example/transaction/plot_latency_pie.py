import pandas as pd
import matplotlib.pyplot as plt
import os

df = pd.read_csv('/home/xiaoqing_wen/braft/example/transaction/runtime_stats/experiment_results.csv')

df = df.dropna()
df = df[df['Real_TPS'] > 0]

if len(df) == 0:
    print("No valid data found to plot")
    exit(0)

max_tps_row = df.loc[df['Target_QPS'].idxmax()]

intra_labels = ['Mempool wait', 'Consensus']
intra_sizes = [max_tps_row['Mempool_Intra_ms'], max_tps_row['Consensus1_Intra_ms']]

cross_labels = ['Coord RPC', 'Prep Mem', 'Prep Cons', 'Commit RPC', 'Com Mem', 'Com Cons']
cross_sizes = [
    max_tps_row['Coord_RPC_ms'],
    max_tps_row['Prep_Mem_ms'],
    max_tps_row['Prep_Cons_ms'],
    max_tps_row['Commit_RPC_ms'],
    max_tps_row['Com_Mem_ms'],
    max_tps_row['Com_Cons_ms']
]

# Ensure no negative or zero slices break the pie chart
cross_sizes = [max(0.01, float(x)) for x in cross_sizes]

fig, (ax1, ax2) = plt.subplots(1, 2, figsize=(14, 6))

def func(pct, allvals):
    absolute = int(round(pct/100.*sum(allvals)))
    return f"{pct:.1f}%\n({absolute} ms)"

ax1.pie(intra_sizes, labels=intra_labels, autopct=lambda pct: func(pct, intra_sizes), 
        startangle=90, colors=['#ff9999','#66b3ff'])
ax1.set_title(f"Intra-Shard Latency Breakdown\n(Target QPS: {max_tps_row['Target_QPS']})")

ax2.pie(cross_sizes, labels=cross_labels, autopct=lambda pct: func(pct, cross_sizes), 
        startangle=90, colors=['#ff9999','#66b3ff','#99ff99','#ffcc99', '#c2c2f0', '#ffb3e6'])
ax2.set_title(f"Cross-Shard (2PC) Latency Breakdown\n(Target QPS: {max_tps_row['Target_QPS']})")

plt.tight_layout()
plt.savefig('/home/xiaoqing_wen/braft/example/transaction/runtime_stats/latency_pie.png', dpi=300)
print("Saved latency_pie.png successfully.")
