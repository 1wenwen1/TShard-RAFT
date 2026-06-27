import pandas as pd
import matplotlib.pyplot as plt
import argparse
import os

parser = argparse.ArgumentParser()
parser.add_argument('--fig', type=str, required=True)
parser.add_argument('--csv', type=str, required=True)
args = parser.parse_args()

if not os.path.exists(args.csv):
    print(f"Data file not found: {args.csv}")
    exit()

df = pd.read_csv(args.csv)
TPS_COLUMN = 'Server_All_TPS' if 'Server_All_TPS' in df.columns else 'Real_TPS'

# 统一重命名 Model
df['Display_Model'] = df['Model'].map({
    'default': 'TEEShard', 
    'gearbox': 'RShard(Gearbox)', 
    'ahl': 'RShard(AHL)'
})

colors = {'TEEShard': '#1f77b4', 'RShard(Gearbox)': '#ff7f0e', 'RShard(AHL)': '#2ca02c'}
markers = {'TEEShard': 'o-', 'RShard(Gearbox)': 's--', 'RShard(AHL)': '^:'}

if args.fig == 'Figure_6':
    plt.figure(figsize=(8, 6))
    for model in df['Display_Model'].unique():
        subset = df[df['Display_Model'] == model].sort_values('Target_QPS')
        plt.plot(subset[TPS_COLUMN], subset['P90_Latency_ms'], markers[model], color=colors.get(model, 'k'), label=model, markersize=8, linewidth=2)
    plt.xlabel('Throughput (TPS)', fontsize=12)
    plt.ylabel('P90 Latency (ms)', fontsize=12)
    plt.title('Figure 6: Latency vs. Throughput (WAN)', fontsize=14)
    plt.grid(True, linestyle='--', alpha=0.7)
    plt.legend(fontsize=10)
    plt.savefig(args.csv.replace('.csv', '.png'), bbox_inches='tight')

elif args.fig == 'Figure_9':
    fig, ax1 = plt.subplots(figsize=(8, 6))
    ax2 = ax1.twinx()
    for model in df['Display_Model'].unique():
        subset = df[df['Display_Model'] == model].sort_values('Shards')
        line_style = markers[model].replace('-', '-').replace('--','--').replace(':','-.')
        ax1.plot(subset['Shards'], subset[TPS_COLUMN], line_style, marker=markers[model][0], color=colors.get(model,'k'), label=f'{model} (TPS)', linewidth=2)
        ax2.plot(subset['Shards'], subset['P90_Latency_ms'], line_style, marker=markers[model][0], color=colors.get(model,'k'), alpha=0.5, label=f'{model} (Lat)', linewidth=2)
        
    ax1.set_xlabel('Number of Shards', fontsize=12)
    ax1.set_ylabel('Throughput (TPS)', fontsize=12)
    ax2.set_ylabel('P90 Latency (ms)', fontsize=12)
    plt.title('Figure 9: Varying Shard Size', fontsize=14)
    ax1.grid(True, linestyle='--', alpha=0.7)
    lines1, labels1 = ax1.get_legend_handles_labels()
    lines2, labels2 = ax2.get_legend_handles_labels()
    ax1.legend(lines1 + lines2, labels1 + labels2, loc='upper left', fontsize=9)
    plt.savefig(args.csv.replace('.csv', '.png'), bbox_inches='tight')

elif args.fig == 'Figure_4':
    payloads = [0, 128, 512, 1024, 2048]
    repeats = len(df) // len(payloads)
    assigned = []
    for p in payloads:
        assigned.extend([p] * repeats)
    df['Payload'] = assigned[:len(df)]
    
    fig, ax1 = plt.subplots(figsize=(8, 6))
    ax2 = ax1.twinx()
    for model in df['Display_Model'].unique():
        subset = df[df['Display_Model'] == model]
        ax1.plot(subset['Payload'], subset[TPS_COLUMN], markers[model][:2], color=colors.get(model,'k'), label=f'{model} (TPS)')
        ax2.plot(subset['Payload'], subset['P90_Latency_ms'], markers[model][0]+'--', color=colors.get(model,'k'), alpha=0.5, label=f'{model} (Lat)')
    
    ax1.set_xlabel('Payload Size (Bytes)', fontsize=12)
    ax1.set_ylabel('Throughput (TPS)', fontsize=12)
    ax2.set_ylabel('P90 Latency (ms)', fontsize=12)
    plt.title('Figure 4: Varying size of payloads', fontsize=14)
    ax1.grid(True, linestyle='--', alpha=0.7)
    ax1.set_xticks(payloads)
    lines1, labels1 = ax1.get_legend_handles_labels()
    lines2, labels2 = ax2.get_legend_handles_labels()
    ax1.legend(lines1 + lines2, labels1 + labels2, loc='upper right', fontsize=9)
    plt.savefig(args.csv.replace('.csv', '.png'), bbox_inches='tight')

elif args.fig == 'Figure_5':
    batches = [100, 200, 400, 800, 1600]
    repeats = len(df) // len(batches)
    assigned = []
    for b in batches:
        assigned.extend([b] * repeats)
    df['Batch'] = assigned[:len(df)]
    
    fig, ax1 = plt.subplots(figsize=(8, 6))
    ax2 = ax1.twinx()
    for model in df['Display_Model'].unique():
        subset = df[df['Display_Model'] == model]
        ax1.plot(subset['Batch'], subset[TPS_COLUMN], markers[model][:2], color=colors.get(model,'k'), label=f'{model} (TPS)')
        ax2.plot(subset['Batch'], subset['P90_Latency_ms'], markers[model][0]+'--', color=colors.get(model,'k'), alpha=0.5, label=f'{model} (Lat)')
    
    ax1.set_xlabel('Batch Size', fontsize=12)
    ax1.set_ylabel('Throughput (TPS)', fontsize=12)
    ax2.set_ylabel('P90 Latency (ms)', fontsize=12)
    plt.title('Figure 5: Varying batch size in WAN', fontsize=14)
    ax1.grid(True, linestyle='--', alpha=0.7)
    ax1.set_xticks(batches)
    lines1, labels1 = ax1.get_legend_handles_labels()
    lines2, labels2 = ax2.get_legend_handles_labels()
    ax1.legend(lines1 + lines2, labels1 + labels2, loc='upper left', fontsize=9)
    plt.savefig(args.csv.replace('.csv', '.png'), bbox_inches='tight')

print(f"Saved plot strictly for {args.fig} to {args.csv.replace('.csv', '.png')}")
