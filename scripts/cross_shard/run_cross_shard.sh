#!/bin/bash
# ============================================================================
# cross_shard/run_cross_shard.sh
# 用法: bash cross_shard/run_cross_shard.sh
#
# 实验: 跨链性能对比 —— teeshard vs ahl_ref —— 一个 CSV, 直接喂 plot_cross_shard.py
#
# 为什么需要这个脚本 (而不是继续用 run.sh / run_ahlref.sh):
#   run.sh       只跑 teeshard, 写 cross_shard.csv
#   run_ahlref.sh 只跑 ahl_ref, 写 cross_shard_ahlref.csv
#   两者各写各的文件, 而 plot_cross_shard.py 的契约是**一个 CSV + Model 列**
#   (required = {"Model","Nodes","Server_All_TPS","P90_Cross_ms"}, 按模型分组画柱).
#   分成两个文件就画不出对比图 —— 而跨链实验的全部意义就是这个对比.
#   本脚本把两个模型写进同一个 CSV, 并让它们在同一 (规模, cross_ratio) 下背靠背
#   运行, 避免机器热漂移/网络抖动只影响其中一个模型.
#
# 两个模型的区别 (用户口径, 已对代码核实):
#   teeshard : transaction_server,            EC on,  25x40  @1000, 跨链走自带 2PC coordinator
#   ahl_ref  : transaction_server_ahlref,     EC off, 8x125 @1000 + RefC, 跨链走参考委员会 R
#   注意仓库里还有第三个二进制 transaction_server_ahl (server_ahl.cpp), 没有任何
#   runner 用它, 不要和 ahl 模式混淆.
#
# 可变参数 (全部可用环境变量覆盖):
#   NET_ENV=lan|wan        网络环境       (默认 wan)
#   MODEL_LIST             模型列表       (默认 teeshard,ahl_ref)
#   CROSS_RATIOS           跨链比例       (默认 0,10,30,50,100)
#   NODE_COUNTS            节点规模       (默认 1000)
#   AHL_REF_NODE_COUNT     RefC 规模      (默认 20)
#   DURATION_SEC / WARMUP_S                (默认 10 / 5)
#
# 例:
#   # 只跑 1000 节点 WAN 主结果 (默认)
#   bash cross_shard/run_cross_shard.sh
#   # 小规模快速验证管道
#   NODE_COUNTS=100 DURATION_SEC=10 WARMUP_S=3 bash cross_shard/run_cross_shard.sh
#   # LAN
#   NET_ENV=lan bash cross_shard/run_cross_shard.sh
#
# 输出: runtime_stats/scalability/cross_shard/<LAN|WAN>/cross_shard_unified.csv
# ============================================================================
set -euo pipefail

# ==================== 定位 controller_dist_core ====================
# 不写死相对层级: 从脚本所在目录逐级向上找 scalability/_lib.sh + cluster_experiement.sh
# 这两个锚点. 于是脚本放在 cross_shard/ 还是 cross_shard/<NET>/ 下都能跑.
# 写死 "${SCRIPT_DIR}/../scalability" 只在放对位置时成立, 挪一层就在 source 之前炸掉.
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

_find_root() {
    local d="$1"
    while [ -n "${d}" ] && [ "${d}" != "/" ]; do
        if [ -f "${d}/scalability/_lib.sh" ] && [ -f "${d}/cluster_experiement.sh" ]; then
            printf '%s' "${d}"
            return 0
        fi
        d="$(dirname "${d}")"
    done
    return 1
}

ROOT_DIR="$(_find_root "${SCRIPT_DIR}")" || {
    echo "[error] cannot locate controller_dist_core from ${SCRIPT_DIR}"
    echo "[error]   expected an ancestor dir containing scalability/_lib.sh and cluster_experiement.sh"
    exit 1
}
SCALABILITY_DIR="${ROOT_DIR}/scalability"
CROSS_SHARD_DIR="${ROOT_DIR}/cross_shard"

# SCALABILITY_DIR 必须在 source 之前设好: _lib.sh 在 source 的那一刻就要读
# ${SCALABILITY_DIR}/model_config.env, 晚一步会在 set -u 下报未绑定变量.
LIB="${SCALABILITY_DIR}/_lib.sh"
source "${LIB}"

RUNNER="${ROOT_DIR}/cluster_experiement.sh"
# 拆分解析器: 同时产出 P90_Intra_ms 与 P90_Cross_ms, 这是"跨链/非跨链"分开看的前提.
# (append_csv.py 只给一个混合的 P90_Latency_ms, 对比跨链必须用这个.)
APPEND_CSV="${ROOT_DIR}/append_csv_cross_ratio.py"

# ==================== 网络环境 ====================
# LAN=无人工延迟; WAN=100ms tc netem. 两者的 CSV 分目录存放, 绝不互相覆盖.
NET_ENV="${NET_ENV:-wan}"
case "${NET_ENV}" in
    lan) NET_DIR="LAN"; WAN_DELAY_MS=0;   WAN_USE_TC=false ;;
    wan) NET_DIR="WAN"; WAN_DELAY_MS=100; WAN_USE_TC=true  ;;
    *) echo "[error] NET_ENV must be lan or wan, got '${NET_ENV}'"; exit 1 ;;
esac

# ==================== 模型 ====================
# 顺序即运行顺序: 同一 (规模, cross_ratio) 下两个模型背靠背跑.
IFS=',' read -r -a MODELS <<< "${MODEL_LIST:-teeshard,ahl_ref}"
for m in "${MODELS[@]}"; do
    case "${m}" in
        teeshard|ahl_ref) ;;
        *) echo "[error] unsupported model '${m}' (this script does teeshard + ahl_ref only)"; exit 1 ;;
    esac
done

# ==================== 可变实验参数 ====================
# 默认值刻意拉高到 50/100: RefC 要成为瓶颈需要**高跨链比例**。cr=10 时
# ahl_ref 只有 ~346 条跨链/s 过 RefC, 远没压满, 测出来的"优势"是噪声。
#
# 负载口径: QPS 是 per-shard 的, 两个模型的 shard 数不同 (25 vs 8), 所以
# **总 offered QPS 不同, TPS 不可跨模型比较**. 本实验只比 per-shard 延迟:
# 每个分片承受的 offered 负载相同, P90_Cross_ms 因此可比. 看 TPS 会被
# shard 数差异带偏 —— 这是本脚本存在的意义, 别拿 Real_TPS 做结论.
CROSS_RATIOS="${CROSS_RATIOS:-0,50,100}"
IFS=' ' read -r -a NODE_COUNTS <<< "${NODE_COUNTS:-1000}"

# RefC 规模. 20 是**刻意的偏离** (论文口径是一个分片那么多, 即 125), 理由与代价见
# ahl_ref/README_AHL_REF.md "Deliberate deviations" item 4: 20 让总逻辑副本数
# 从 1125 降到 1020, 与 TEEShard 的 1000 配平, 消除只有 AHL 承担的 15% proc/box
# 资源惩罚. 代价是委员会被攻陷概率升到 1.30e-02 —— 可接受仅因为本实现的 R 是
# braft raft (CFT), 规模本来就不是安全边界. 不要在没有 item 4 披露的地方引用 20.
AHL_REF_NODE_COUNT="${AHL_REF_NODE_COUNT:-20}"
REF_GROUP="${REF_GROUP:-RefC}"
REF_DEBUG="${REF_DEBUG:-false}"

# ==================== 每模型 shard 表 ====================
# 按节点规模索引, 与既有脚本的表保持一致, 保证新数据能和已发布数据同图比较.
#   teeshard: cross_shard/WAN/run.sh 的表 (5x20, 7x29, 15x34, 25x40)
#   ahl_ref : cross_shard/WAN/run_ahlref.sh 的表 (2x50, 2x100, 4x125, 8x125)
# 未被 NODE_COUNTS 覆盖到的规模就是死条目, 不影响运行.
declare -A TS_SHARDS=( [100]=5  [200]=7  [500]=15 [1000]=25 )
declare -A TS_REPS=(   [100]=20 [200]=29 [500]=34 [1000]=40 )
declare -A AR_SHARDS=( [100]=2  [200]=2  [500]=4  [1000]=8  )
declare -A AR_REPS=(   [100]=50 [200]=100 [500]=125 [1000]=125 )

# ==================== QPS (per shard) ====================
# 默认 300/shard 是**明显不饱和**的工作点, 用来测"干净的协议固有延迟"—— 两边都
# 不排队, P90_Cross 反映的就是协议本身的开销.
#
# 想测 AHL 的跨链瓶颈就反过来: 保持高 cross_ratio 并**往上加压**, 直到 ahl_ref
# 的 Real_TPS 开始掉. 那组数据和这组的用途不同, 别混.
#
# ⚠️ 这里刻意用 TS_SAT_QPS / AR_SAT_QPS 两个**本脚本自己的**变量名, 而不是直接读
# SAT_QPS_TEESHARD_WAN / SAT_QPS_AHL_WAN. 原因: 上面的 `source _lib.sh` 会**无条件**
# 重新赋值那两个名字 (_lib.sh:61-62 从 model_config.env 的 TEESHARD_SAT_QPS_WAN /
# AHL_SAT_QPS_WAN 取, 而 model_config.env 本身也是无条件赋值). 后果是:
#   * 命令行 `SAT_QPS_AHL_WAN=300` 会被 _lib.sh 覆盖回去
#   * 写成 "${SAT_QPS_AHL_WAN:-300}" 也没用 —— 变量已被设值, `:-` 默认值不生效
# 所以要么硬赋值, 要么换一个没人碰的名字. 这里用后者, 保留可覆盖性:
#   TS_SAT_QPS=300 AR_SAT_QPS=300 bash run_cross_shard.sh
if [ "${NET_DIR}" = "WAN" ]; then
    TS_SAT_QPS="${TS_SAT_QPS:-300}"
    AR_SAT_QPS="${AR_SAT_QPS:-300}"
else
    TS_SAT_QPS="${TS_SAT_QPS:-3000}"
    AR_SAT_QPS="${AR_SAT_QPS:-3000}"
fi

# ==================== 固定参数 (两模型必须一致) ====================
FIXED_BATCH=400
FIXED_PAYLOAD=512
DURATION_SEC="${DURATION_SEC:-10}"
WARMUP_S="${WARMUP_S:-5}"
TARGET_QPS_IS_PER_SHARD=true
BLOCK_INT="${BLOCK_INT:-10}"
ACCOUNT_NUM="${ACCOUNT_NUM:-1000000}"
CLIENT_THREAD_NUM="${CLIENT_THREAD_NUM:-150}"
TIMEOUT_MS="${TIMEOUT_MS:-20000}"
MAX_INFLIGHT="${MAX_INFLIGHT:-200000000}"
BASE_PORT="${BASE_PORT:-8100}"
PORT_STRIDE="${PORT_STRIDE:-100}"

# ==================== 远程环境 ====================
HOSTS_CSV="${HOSTS_CSV:-}"
REMOTE_USER="${REMOTE_USER:-root}"
REMOTE_WORK_DIR="${REMOTE_WORK_DIR:-/root/braft/example/transaction}"
LOCAL_WORK_DIR="${LOCAL_WORK_DIR:-${ROOT_DIR}}"
CLI_BIN="${CLI_BIN:-${ROOT_DIR}/bin/braft_cli}"
KEY_FILE="${KEY_FILE:-${ROOT_DIR}/TShard.pem}"

SSH_CONNECT_TIMEOUT="${SSH_CONNECT_TIMEOUT:-30}"
SSH_CONNECTION_ATTEMPTS="${SSH_CONNECTION_ATTEMPTS:-1}"
SSH_SERVER_ALIVE_INTERVAL="${SSH_SERVER_ALIVE_INTERVAL:-5}"
SSH_SERVER_ALIVE_COUNT_MAX="${SSH_SERVER_ALIVE_COUNT_MAX:-1}"
SERVER_READY_TIMEOUT_SEC="${SERVER_READY_TIMEOUT_SEC:-300}"
SERVER_READY_CHECK_INTERVAL_SEC="${SERVER_READY_CHECK_INTERVAL_SEC:-1}"
SERVER_READY_CONNECT_TIMEOUT_SEC="${SERVER_READY_CONNECT_TIMEOUT_SEC:-0.3}"

# ==================== 输出 ====================
RESULTS_DIR="${RESULTS_DIR:-${ROOT_DIR}/runtime_stats/scalability/cross_shard/${NET_DIR}}"
RESULTS_CSV="${RESULTS_CSV:-${RESULTS_DIR}/cross_shard_unified.csv}"
DEBUG_DIR="${DEBUG_DIR:-${RESULTS_DIR}/debug_unified}"

# ==================== 依赖检查 ====================
[ -f "${RUNNER}" ] || { echo "[error] runner not found: ${RUNNER}"; exit 1; }
[ -f "${APPEND_CSV}" ] || { echo "[error] append_csv not found: ${APPEND_CSV}"; exit 1; }
# ahl_ref 需要 runner 有 RefC wiring; 缺 ref_peer_host 说明 runner 太旧.
for m in "${MODELS[@]}"; do
    if [ "${m}" = "ahl_ref" ] && ! grep -q "ref_peer_host" "${RUNNER}"; then
        echo "[error] runner has no RefC support: ${RUNNER} missing ref_peer_host()"
        exit 1
    fi
done
# 每模型的 shard 表必须覆盖所有请求的规模, 否则下面按下标取值会得到空串.
for nc in "${NODE_COUNTS[@]}"; do
    for m in "${MODELS[@]}"; do
        if [ "${m}" = "teeshard" ] && [ -z "${TS_SHARDS[${nc}]:-}" ]; then
            echo "[error] no teeshard shard table for NODE_COUNTS=${nc}"; exit 1
        fi
        if [ "${m}" = "ahl_ref" ] && [ -z "${AR_SHARDS[${nc}]:-}" ]; then
            echo "[error] no ahl_ref shard table for NODE_COUNTS=${nc}"; exit 1
        fi
    done
done
[ -z "${HOSTS_CSV}" ] && {
    for f in "${ROOT_DIR}/deployment_tdx/priv_ip.txt" "${ROOT_DIR}/deployment/priv_ip.txt" "${ROOT_DIR}/deployment/ip.txt"; do
        [ -s "$f" ] && { HOSTS_CSV="$(paste -sd ',' "$f")"; echo "[auto] HOSTS_CSV=${HOSTS_CSV}"; break; }
    done
}
[ -z "${HOSTS_CSV}" ] && { echo "[error] HOSTS_CSV is empty"; exit 1; }

mkdir -p "${DEBUG_DIR}"
# 默认 true: 每次实验从空 CSV 开始, 避免上一次的残留行混进本次对比.
# 想跨多次调用累积就 RESET_RESULTS=false.
RESET_RESULTS="${RESET_RESULTS:-true}"
init_csv "${RESULTS_CSV}" "${RESET_RESULTS}"

apply_wan_netem
trap clear_wan_netem EXIT

# ==================== Banner ====================
echo "================================================================================"
echo "=== Cross-Shard Comparison: ${MODELS[*]} — ${NET_DIR} ==="
echo "node counts:  ${NODE_COUNTS[*]}"
echo "cross_ratios: ${CROSS_RATIOS}"
echo "batch=${FIXED_BATCH}  payload=${FIXED_PAYLOAD}  duration=${DURATION_SEC}s  warmup=${WARMUP_S}s"
if [ "${NET_DIR}" = "WAN" ]; then
    echo "WAN_DELAY_MS=${WAN_DELAY_MS}  WAN_USE_TC=${WAN_USE_TC}"
else
    echo "LAN: no artificial delay"
fi
for nc in "${NODE_COUNTS[@]}"; do
    for m in "${MODELS[@]}"; do
        if [ "${m}" = "teeshard" ]; then
            echo "  [${nc}] teeshard : ${TS_SHARDS[${nc}]} shards x ${TS_REPS[${nc}]} = $(( TS_SHARDS[${nc}] * TS_REPS[${nc}] )) nodes, EC=on,  qps=${TS_SAT_QPS}/shard"
        else
            echo "  [${nc}] ahl_ref  : ${AR_SHARDS[${nc}]} shards x ${AR_REPS[${nc}]} = $(( AR_SHARDS[${nc}] * AR_REPS[${nc}] )) data + RefC ${AHL_REF_NODE_COUNT} = $(( AR_SHARDS[${nc}] * AR_REPS[${nc}] + AHL_REF_NODE_COUNT )) logical, EC=off, qps=${AR_SAT_QPS}/shard"
        fi
    done
done
echo "csv: ${RESULTS_CSV}"
echo "================================================================================"

split_csv "${CROSS_RATIOS}" _cross_ratios

# ==================== 主循环 ====================
# 规模 → cross_ratio → 模型: 模型在最内层, 同一个 (规模, cross_ratio) 的两个模型
# 连续运行, 中间只隔一次集群重启. 机器热漂移和网络抖动因此大致均摊到两个模型上.
for nc in "${NODE_COUNTS[@]}"; do
    for cr in "${_cross_ratios[@]}"; do
        for m in "${MODELS[@]}"; do
            # 每个分支显式重置**全部**模型相关全局变量.
            # 这些是同一个 shell 的全局变量, _lib.sh 的 run_one_model 会透传
            # REF_NODE_COUNT/REF_GROUP/REF_DEBUG/SERVER_BIN/ENABLE_EC 给 runner.
            # 漏掉任何一个, 上一个模型的值就会泄漏到下一个模型 —— 最危险的是
            # REF_NODE_COUNT: ahl_ref 跑完后 teeshard 会凭空多出 RefC 节点.
            REF_GROUP="${REF_GROUP}"
            REF_DEBUG="${REF_DEBUG}"
            SERVER_EXTRA_ARGS=""
            CLIENT_EXTRA_ARGS=""
            FORCE_DISTRIBUTED_LEADER="true"
            ENABLE_EC_SET=1

            case "${m}" in
                teeshard)
                    shard_num="${TS_SHARDS[${nc}]}"
                    shard_size="${TS_REPS[${nc}]}"
                    sat_qps="${TS_SAT_QPS}"
                    SERVER_BIN="transaction_server"
                    ENABLE_EC=true
                    REF_NODE_COUNT=0
                    MODEL_PARAMS_PREFIX=""
                    ;;
                ahl_ref)
                    shard_num="${AR_SHARDS[${nc}]}"
                    shard_size="${AR_REPS[${nc}]}"
                    sat_qps="${AR_SAT_QPS}"
                    SERVER_BIN="transaction_server_ahlref"
                    # AHL 一律关 EC (与 cluster_experiment.env 的 AHL_ENABLE_EC=false 一致).
                    ENABLE_EC=false
                    REF_NODE_COUNT="${AHL_REF_NODE_COUNT}"
                    # RefC 是**额外**委员会, 不占数据节点预算. 两个数都写进 params,
                    # 否则审稿人会把 1020 对 1000 读成不一致.
                    MODEL_PARAMS_PREFIX="proto=ref_committee;ref_group=${REF_GROUP};ref_nodes=${AHL_REF_NODE_COUNT};data_nodes=$(( shard_num * shard_size ));total_logical_replicas=$(( shard_num * shard_size + AHL_REF_NODE_COUNT ))"
                    ;;
            esac

            echo ""
            echo "===== [${nc} nodes | cross_ratio=${cr}] model=${m} (${shard_num} x ${shard_size}) ====="

            run_one_model "${m}" "${shard_num}" "${shard_size}" "${sat_qps}" \
                "${FIXED_BATCH}" "${FIXED_PAYLOAD}" "${cr}"

            # RefC 的健康检查只对 ahl_ref 有意义, 而 runner 的 [logs] RefC 行是
            # 自己打的 —— 这里只做一次显式提醒, 免得跑完 8 个配置才发现协调层没起来.
            if [ "${m}" = "ahl_ref" ] && [ "${REF_NODE_COUNT}" -gt 0 ]; then
                echo "[hint] ahl_ref: 判定标准是上面 runner 打的"
                echo "       [logs] RefC: Ref-DBG lines=N RefC BLOCK_COMMITTED lines=M"
                echo "       N>0 且 M>0 才算协调层真的 engaged. 任一为 0 则本次数据无效."
            fi
        done
    done
done

echo ""
echo "=== Cross-shard comparison done (${NET_DIR}). CSV: ${RESULTS_CSV} ==="
echo ""
echo "  【结论只看延迟, 不要看 TPS】"
echo "    P90_Cross_ms  ← 这是唯一的对比指标 (participant 分片侧: 客户端盖戳 -> 接收方应用提交)"
echo "    P90_Intra_ms  ← 同 model 的 intra 基线, 用来判断跨链开销"
echo "    Real_TPS / Server_All_TPS / Block_TPS ← 忽略: 两模型 shard 数不同 (25 vs 8),"
echo "        总 offered QPS 不同, 这些列不可跨模型比较."
echo ""
echo "  【读数的前提】"
echo "    1. cross_ratio=0 行是同一模型的 intra 基线, 不是另一个模型的对照."
echo ""
echo "    2. CrossReply 三列只有 ahl_ref 有值. TEEShard 的 P90_CrossReply_ms / P90_AckWait_ms"
echo "       / Avg_RefTotal_ms 恒为 0.00 —— 那是【未测量】, 不是【更快】. 判据是"
echo "       CrossReply_Lines: 该列为 0 就说明这个模型根本没发过这行日志."
echo "       (原因: 发 cross-reply 需要改 braft_src/server.cpp, 而那会污染 Gearbox /"
echo "        ahl 模式 / scalability 共用 append_csv.py 时的 Matched_Lines, 所以刻意没同步.)"
echo ""
echo "    3. teeshard vs ahl_ref 的公平对比用 P90_Cross_ms —— 两边都在 participant 侧、"
echo "       公式与发射行逐行同构 (已验证), 窗口严格一致, 且 RefC 的额外两跳与两轮共识"
echo "       都落在它的 Coord_RPC / Commit_RPC 里. 新列的作用是【拆解】AHL 多出来的"
echo "       委员会尾部, 不是替代这个对比."
echo ""
echo "    4. ahl_ref 的 Block_TPS 目前恒为 0 (待查), 别用它."
echo "    5. AHL 模式 PhaseSum < Latency 是预期行为, 只比端到端."
echo "    6. 节点数必须匹配机器数: N 台机器最多约 20 proc/box, 否则全是 CPU 争用噪声."
echo "       例: 5 台机器跑 1000 节点 = 200 proc/box, 此时任何结论都不成立."
echo ""
echo "    出图: python cross_shard/plot_cross_shard.py --csv ${RESULTS_CSV}"
