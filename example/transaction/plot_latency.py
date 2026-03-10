import re
import os
import statistics
import numpy as np
import matplotlib.pyplot as plt

def plot_latency(file_path, out_file, shard_name):
    # 提取格式： [E2E-Latency-Sample] TxId=xxx Latency=12345us
    latency_pattern = re.compile(r'Latency=(\d+)us')
    latencies = []
    
    print("========================================================")
    print(f"正在解析 {shard_name} 的日志文件: {file_path} ...")
    
    if not os.path.exists(file_path):
        print(f"警告: 日志文件未找到: {file_path}\n")
        return

    with open(file_path, 'r', encoding='utf-8') as f:
        for line in f:
            if 'E2E-Latency' in line:
                match = latency_pattern.search(line)
                if match:
                    lat = int(match.group(1))
                    latencies.append(lat)
                    
    if not latencies:
        print(f"未在 {shard_name} 提取到任何数据。\n")
        return

    print(f"{shard_name} 解析完毕！共捕获到 {len(latencies)} 条 2PC E2E 延迟数据。")

    # 计算统计值 (P50, Mean, P99)
    mean_lat = statistics.mean(latencies)
    median_lat = statistics.median(latencies)
    # 利用 numpy 极速计算 99 分位数
    p99_lat = np.percentile(latencies, 99)
    
    print(f"==> {shard_name} 延迟平均值 (Mean) : {mean_lat:.0f} us  ({mean_lat/1000:.3f} ms)")
    print(f"==> {shard_name} 延迟中位数 (P50)  : {median_lat:.0f} us  ({median_lat/1000:.3f} ms)")
    print(f"==> {shard_name} 延迟长尾   (P99)  : {p99_lat:.0f} us  ({p99_lat/1000:.3f} ms)")

    # ---------------- 🌟 引入判断标准 1 🌟 ----------------
    # 长尾比例：P99 / P50
    ratio = p99_lat / median_lat if median_lat > 0 else 0
    print(f"\n【诊断指标 1 分析】 长尾效放大指数 (P99 / P50) : {ratio:.2f}")
    
    if ratio < 3:
        print("【健康结论】: 🟢 系统状态极佳，排队处理极其丝滑，完全没有长尾现象。")
    elif ratio <= 5:
        print("【健康结论】: 🟡 正常范围波动，略微排队，系统抗压健康。")
    elif ratio <= 10:
        print("【健康结论】: 🟠 预警：亚健康风险！请求已开始长队积压，尾部分布放大！")
    else:
        print("【健康结论】: 🔴 危险：严重过载崩溃！长尾请求阻塞极度严重被放大了 10 倍以上，吞吐已被彻底打穿！")
    print("--------------------------------------------------------\n")

    # 开始绘图：随时间变化的曲线
    plt.figure(figsize=(14, 7))
    
    # 数据的纵列Index代表时间流逝
    x_axis = range(len(latencies))
    
    # 自适应抽样，保证图上只画大约 1 万个点防止卡死
    sample_rate = max(1, len(latencies) // 10000) 
    
    plt.scatter(
        x_axis[::sample_rate], latencies[::sample_rate], 
        alpha=0.3, s=2, color='#1f77b4', 
        label=f'Latency Curve (sampled 1/{sample_rate})'
    )

    # 画水平基准线 (增加对 P99 的绘制)
    plt.axhline(y=mean_lat, color='red', linestyle='--', linewidth=2, label=f'Mean = {mean_lat:.0f} us')
    plt.axhline(y=median_lat, color='green', linestyle='-', linewidth=2, label=f'Median P50 = {median_lat:.0f} us')
    plt.axhline(y=p99_lat, color='darkorange', linestyle='-.', linewidth=2, label=f'Tail P99 = {p99_lat:.0f} us')

    # 配置图表外观
    plt.title(f'Server 2PC E2E Latency Trend Over Time ({shard_name})', fontsize=16)
    plt.xlabel('Request Sequence (Time Progress ->)', fontsize=12)
    plt.ylabel('End-to-End Latency (us)', fontsize=12)
    plt.legend()
    plt.grid(True, linestyle=':', alpha=0.7)

    # 导出文件到指定目录
    os.makedirs(os.path.dirname(out_file), exist_ok=True)
    
    plt.savefig(out_file, dpi=300, bbox_inches='tight')
    print(f"{shard_name} 图像已成功渲染并保存为: {out_file}\n")
    
    # ★ 关键：避免串图
    plt.close()

if __name__ == '__main__':
    # 循环遍历 3 个 Shard
    for i in range(1, 4):
        in_file = f'/home/xiaoqing_wen/braft/example/transaction/runtime/Shard{i}_node0/server.log'
        out_file = f'/home/xiaoqing_wen/braft/example/transaction/runtime_stats/server_latency_trend{i}.png'
        plot_latency(in_file, out_file, f"Shard{i}")
