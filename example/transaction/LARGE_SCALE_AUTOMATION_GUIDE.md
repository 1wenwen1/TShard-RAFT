# 大规模自动化实验指南

本文档对应以下新文件：
- `cluster_experiment.env`
- `cluster_experiment_auto.sh`
- `plot_latency.py`（已升级为动态 shard/node 发现）

目标：
- 支持按环境变量配置机器 IP 和每台机器节点数。
- 支持批量测试多组参数（`batch size` / `shard size` / `target qps`）。
- 自动汇总日志并生成可视化图。
- 与当前小规模实验兼容。

## 1. 你当前脚本的自动化能力评估

当前 `cluster_experiement.sh` 的限制：
- `SHARD_NUM=3`、`NODE_PER_SHARD=3`、`HOSTS` 基本写死，扩展成本高。
- 参数矩阵（不同 batchsize/shardsize/qps）需要手工改脚本重复跑。
- 可视化仅适配固定规模，扩展后容易漏读日志。

新方案改进点：
- 所有关键配置迁移到 `cluster_experiment.env`。
- 自动按 `HOSTS_CSV + NODES_PER_HOST_CSV` 构建节点池。
- 支持参数矩阵笛卡尔积批量跑实验。
- 每组实验自动输出独立目录与汇总 CSV。
- 画图脚本支持 `--runtime-dir` / `--output-dir` / 动态 shard 发现。

## 2. 环境准备

在本机确保：
1. 已编译 `transaction_server` / `transaction_client`。
2. 已安装 `python3` 和 `matplotlib`。
3. 已安装 `sshpass`。
4. 本机能 SSH 到所有远程机器（密码在 env 中）。

## 3. 配置文件说明（cluster_experiment.env）

重点字段：
- `HOSTS_CSV`：机器 IP 列表。
- `NODES_PER_HOST_CSV`：每台机器可承载节点数，与 HOSTS 一一对应。
- `SHARD_NUM_LIST`：要测试的 shard 数列表（逗号分隔）。
- `REPLICAS_PER_SHARD_LIST`：每个 shard 的副本数列表。
- `MAX_ITEMS_LIST`：batch size（对应 `-max_items_per_block`）。
- `TARGET_QPS_LIST`：压测注入吞吐列表。

注意约束：
- 每组实验需满足：`shard_num * replicas_per_shard <= sum(NODES_PER_HOST_CSV)`。
- 不满足时脚本会自动跳过该参数组合。

## 4. 大规模（5机*20节点）示例配置

可在 `cluster_experiment.env` 中设置：

```bash
HOSTS_CSV=10.0.0.1,10.0.0.2,10.0.0.3,10.0.0.4,10.0.0.5
NODES_PER_HOST_CSV=20,20,20,20,20

SHARD_NUM_LIST=10,20
REPLICAS_PER_SHARD_LIST=5
MAX_ITEMS_LIST=50,100,200
TARGET_QPS_LIST=1000,2000,4000

DURATION_SEC=180
CROSS_RATIO=40
SYNC_BINARIES=true
```

上述将跑出 `2 * 1 * 3 * 3 = 18` 组实验。

## 5. 运行命令

在 `example/transaction` 目录执行：

```bash
chmod +x cluster_experiment_auto.sh
./cluster_experiment_auto.sh ./cluster_experiment.env
```

## 6. 结果目录结构

每组实验会生成：
- `runtime_runs/<run_tag>/...`：原始运行日志与合并日志。
- `runtime_stats/<run_tag>/server_latency_trend*.png`：每个 shard 图像。
- `runtime_stats/experiment_summary.csv`：所有参数组合汇总索引。

## 7. 小规模兼容示例（当前环境）

你可以直接使用以下值验证兼容：

```bash
HOSTS_CSV=10.16.24.64,10.16.67.95,10.16.118.216
NODES_PER_HOST_CSV=3,3,3
SHARD_NUM_LIST=3
REPLICAS_PER_SHARD_LIST=3
MAX_ITEMS_LIST=100
TARGET_QPS_LIST=100
DURATION_SEC=120
```

执行步骤：
1. `cd /home/xiaoqing_wen/braft/example/transaction`
2. 编辑 `cluster_experiment.env`（按上面值）
3. `chmod +x cluster_experiment_auto.sh`
4. `./cluster_experiment_auto.sh ./cluster_experiment.env`
5. 查看输出：
   - `runtime_runs/<run_tag>/client_test.log`
   - `runtime_stats/<run_tag>/server_latency_trend1.png`
   - `runtime_stats/<run_tag>/server_latency_trend2.png`
   - `runtime_stats/<run_tag>/server_latency_trend3.png`

## 8. 结果准确性检查建议

每次实验后建议核对：
1. `runtime_runs/<run_tag>/Shard*_merged/server.log` 行数是否明显大于 0。
2. 图中 intra/cross 颜色区分是否正常（蓝/红）。
3. `client_test.log` 是否有 FINAL REPORT 或稳定统计输出。
4. `experiment_summary.csv` 是否新增一行对应当前 run_tag。

如果某组图为空：
- 优先检查对应 shard 的 merged 日志是否有 `E2E-Latency`。
- 检查 leader 是否频繁迁移导致日志稀疏（可先关闭 `FORCE_DISTRIBUTED_LEADER` 做对照）。
