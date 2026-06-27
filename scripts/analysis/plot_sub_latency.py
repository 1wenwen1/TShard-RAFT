import pandas as pd
import matplotlib.pyplot as plt
import io

data = """Model,Params,Target_QPS,Shards,Payload,Batch,Real_TPS,P90_Latency_ms,Mempool_Intra_ms,Consensus1_Intra_ms,Coord_RPC_ms,Prep_Mem_ms,Prep_Cons_ms,Commit_RPC_ms,Com_Mem_ms,Com_Cons_ms
gearbox,quorum=0.8,1000,2,512,200,1006.96,25.55,5.74,4.69,15.22,4.57,3.91,0.29,5.12,4.17
gearbox,quorum=0.8,5000,2,512,200,5003.36,25.74,5.76,4.90,11.67,4.63,4.02,0.26,5.06,4.30
gearbox,quorum=0.8,10000,2,512,200,9992.13,30.48,6.17,7.20,15.34,6.33,5.88,0.58,6.05,6.31
gearbox,quorum=0.8,11000,2,512,200,10949.29,34.07,6.82,8.46,17.30,5.66,6.90,0.81,5.42,7.50
gearbox,quorum=0.8,12000,2,512,200,11928.37,41.74,8.01,10.52,21.75,5.44,8.66,1.13,5.49,9.42
gearbox,quorum=0.8,13000,2,512,200,11840.31,64.29,15.01,14.23,33.46,6.04,11.81,2.45,6.04,12.59
gearbox,quorum=0.8,14000,2,512,200,11478.27,277.67,96.42,19.12,118.62,6.54,15.19,3.87,6.48,15.93
gearbox,quorum=0.8,15000,2,512,200,10980.18,1013.86,454.67,19.87,469.14,6.74,15.99,3.92,6.77,16.51
gearbox,quorum=0.8,16000,2,512,200,11160.45,1629.40,846.57,19.82,824.04,6.65,15.74,3.81,6.65,16.42
gearbox,quorum=0.8,17000,2,512,200,10928.91,2400.73,1226.65,20.00,1207.76,6.92,15.60,3.89,6.81,16.35
gearbox,quorum=0.8,18000,2,512,200,10714.76,3109.74,1611.06,21.65,1478.63,6.78,17.56,4.18,6.69,18.30
gearbox,quorum=0.8,19000,2,512,200,10649.69,3807.95,1994.62,22.34,1906.59,7.12,17.83,5.08,6.84,18.40
gearbox,quorum=0.8,20000,2,512,200,10657.57,4556.34,2405.33,21.76,2276.77,7.08,17.67,4.10,6.78,18.34
gearbox,quorum=0.8,25000,2,512,200,10464.35,7203.32,3891.86,21.96,3755.30,7.27,18.47,4.53,7.08,19.11
default,None,1000,5,512,400,1006.71,18.31,5.39,2.58,13.84,4.23,1.89,0.28,4.27,2.13
default,None,5000,5,512,400,4999.66,28.90,5.92,5.03,13.16,5.05,3.29,0.62,5.12,4.10
default,None,10000,5,512,400,9997.35,54.66,9.35,10.54,25.01,5.76,6.79,2.37,5.98,8.86
default,None,20000,5,512,400,14800.39,5148.97,2866.03,76.62,2925.13,22.44,55.25,17.58,20.68,62.43
default,None,25000,5,512,400,13591.43,9184.04,5597.78,80.49,5550.29,25.35,59.72,20.24,23.60,66.53
default,None,27000,5,512,400,13268.10,10729.79,6615.99,84.09,6606.70,25.72,62.00,20.57,23.71,69.23
default,None,11000,5,512,400,10987.50,68.36,10.66,13.35,31.08,6.19,8.75,3.57,6.48,11.26
default,None,12000,5,512,400,11985.88,82.02,11.92,16.79,38.27,6.83,11.33,4.89,6.99,14.32
default,None,13000,5,512,400,12981.25,101.60,13.49,21.72,47.65,7.30,15.14,6.16,7.45,18.95
default,None,14000,5,512,400,13966.03,116.07,14.75,25.99,55.39,7.95,18.92,7.04,8.04,22.88
default,None,15000,5,512,400,14939.65,169.32,21.56,37.94,79.18,10.70,28.39,9.57,10.51,33.76
default,None,16000,5,512,400,15776.20,242.63,40.02,49.99,114.44,13.62,37.01,11.99,13.22,43.59
default,None,17000,5,512,400,15377.62,891.88,351.21,71.09,442.67,20.32,51.06,16.97,19.16,57.75
default,None,18000,5,512,400,15382.22,1640.56,749.41,72.80,837.40,21.41,52.80,16.99,20.22,59.05
"""

df = pd.read_csv(io.StringIO(data))
df = df.sort_values(by='Real_TPS')

# 分离出 default 和 gearbox 数据
df_default = df[df['Model'] == 'default']
df_gearbox = df[df['Model'] == 'gearbox']

# 需要绘制的时延分段列
latency_columns = [
    'P90_Latency_ms', 'Mempool_Intra_ms', 'Consensus1_Intra_ms', 
    'Coord_RPC_ms', 'Prep_Mem_ms', 'Prep_Cons_ms', 
    'Commit_RPC_ms', 'Com_Mem_ms', 'Com_Cons_ms'
]

# 创建图表 (3行3列)
fig, axes = plt.subplots(3, 3, figsize=(18, 15))
fig.suptitle('Latency Segments vs Real TPS (TeeShard vs Gearbox)', fontsize=20, y=1.02)
axes = axes.flatten()

for i, col in enumerate(latency_columns):
    ax = axes[i]
    ax.plot(df_default['Real_TPS'], df_default[col], marker='o', label='TeeShard (5-Shard)', color='blue')
    ax.plot(df_gearbox['Real_TPS'], df_gearbox[col], marker='X', label='Gearbox (2-Shard)', color='red')
    
    ax.set_title(col)
    ax.set_xlabel('Real TPS')
    ax.set_ylabel('Latency (ms)')
    ax.grid(True, linestyle='--', alpha=0.6)
    ax.legend()
    # 使用对数刻度更容易看清长尾崩溃趋势
    if col in ['P90_Latency_ms', 'Mempool_Intra_ms', 'Coord_RPC_ms']:
        ax.set_yscale('log')

plt.tight_layout()
plt.savefig('./latency_segments_comparison.png', dpi=300, bbox_inches='tight')
print("Plot generated at ./latency_segments_comparison.png")
