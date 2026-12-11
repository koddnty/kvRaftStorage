#!/usr/bin/env bash
# ============================================================================
#  kvRaft 集群压测脚本（不依赖任何第三方工具，只用 bash + curl + python3）
#
#  用法:
#    ./kvraft_stress.sh up                     启动 NODES 个节点
#    ./kvraft_stress.sh down                   停掉所有节点
#    ./kvraft_stress.sh leader                 打印当前 leader 的 id
#    ./kvraft_stress.sh status                 打印所有节点状态
#    ./kvraft_stress.sh stress [总数] [并发]    并发打 /push，再校验一致性
#    ./kvraft_stress.sh soak [秒数] [并发]      持续加压 N 秒
#    ./kvraft_stress.sh kill <node_id>         杀掉某个节点（故障注入）
#    ./kvraft_stress.sh restart-all            全停再全起（模拟断电重启）
#
#  环境变量:
#    BIN        kvRaft 可执行文件（默认 <repo>/cmake-build-debug/kvRaft）
#    NODES      节点数（默认 4）
#    PORT_BASE  第一个节点的 HTTP 端口（默认 8666，第 i 个为 PORT_BASE+i）
#    LOGDIR     节点 stdout 日志目录（默认 <repo>/.stress-logs）
# ============================================================================
set -uo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
BIN="${BIN:-$ROOT/cmake-build-debug/kvRaft}"
NODES="${NODES:-4}"
PORT_BASE="${PORT_BASE:-8666}"
LOGDIR="${LOGDIR:-$ROOT/../.stress-logs}"
PIDS=()

need_bin() {
    [ -x "$BIN" ] || { echo "找不到可执行文件: $BIN（先编译，或设置 BIN=...）" >&2; exit 1; }
}

port_of() { echo $((PORT_BASE + $1)); }

start_all() {
    need_bin
    mkdir -p "$LOGDIR"
    for i in $(seq 0 $((NODES - 1))); do
        if pgrep -f "kvRaft -i $i" >/dev/null 2>&1; then continue; fi
        ( stdbuf -oL -eL "$BIN" -i "$i" > "$LOGDIR/n$i.log" 2>&1 & )
    done
    echo "已启动 $NODES 个节点，日志: $LOGDIR"
}

stop_all() {
    pkill -x kvRaft 2>/dev/null
    sleep 1
    pkill -9 -x kvRaft 2>/dev/null
    echo "已停止所有 kvRaft 进程"
}

role_of() {
    curl -s -m 1 "http://127.0.0.1:$(port_of "$1")/status" 2>/dev/null \
        | python3 -c "import sys,json;print(json.load(sys.stdin)['node']['role'].strip())" 2>/dev/null
}

wait_leader() {
    local timeout="${1:-20}"
    for _ in $(seq 1 "$timeout"); do
        for i in $(seq 0 $((NODES - 1))); do
            if [ "$(role_of "$i")" = "Leader" ]; then echo "$i"; return 0; fi
        done
        sleep 1
    done
    return 1
}

status() {
    for i in $(seq 0 $((NODES - 1))); do
        printf 'node%d ' "$i"
        curl -s -m 2 "http://127.0.0.1:$(port_of "$i")/status" 2>/dev/null \
            | python3 -c "
import sys,json
d=json.load(sys.stdin)['node']
print(f\"{d['role']:9s} term={d['term']:<5} commit={d['commit_idx']:<6} last={d['last_log_idx']:<6} persist={d['persist_idx']}\")" 2>/dev/null \
            || echo "(无响应)"
    done
}

# 校验所有节点的 commit/last/persist 是否一致
check_consistency() {
    local out
    out=$(for i in $(seq 0 $((NODES - 1))); do
        curl -s -m 2 "http://127.0.0.1:$(port_of "$i")/status" 2>/dev/null \
            | python3 -c "
import sys,json
d=json.load(sys.stdin)['node']
print(d['id'], d['term'], d['commit_idx'], d['last_log_idx'], d['persist_idx'])" 2>/dev/null
    done)
    echo "$out"
    local n
    n=$(echo "$out" | awk '{print $3,$4,$5}' | sort -u | wc -l)
    if [ "$n" -eq 1 ]; then
        echo "==> 一致 ✅"
        return 0
    else
        echo "==> 不一致 ❌"
        return 1
    fi
}

stress() {
    local total="${1:-40}" conc="${2:-20}"
    local leader
    leader=$(wait_leader 20) || { echo "没有选出的 leader" >&2; return 1; }
    echo "leader=$leader, 发送 $total 条请求（并发 $conc）"
    seq 1 "$total" | xargs -P "$conc" -I{} curl -s -m 3 -o /dev/null \
        "http://127.0.0.1:$(port_of "$leader")/push"
    sleep 3
    check_consistency
}

soak() {
    local secs="${1:-30}" conc="${2:-20}"
    local leader
    leader=$(wait_leader 20) || { echo "没有选出的 leader" >&2; return 1; }
    echo "持续加压 ${secs}s（并发 $conc），leader=$leader"
    local end=$(( $(date +%s) + secs ))
    local sent=0
    while [ "$(date +%s)" -lt "$end" ]; do
        seq 1 "$conc" | xargs -P "$conc" -I{} curl -s -m 3 -o /dev/null \
            "http://127.0.0.1:$(port_of "$leader")/push"
        sent=$((sent + conc))
    done
    echo "发送 $sent 条"
    sleep 3
    check_consistency
}

case "${1:-}" in
    up)           start_all ;;
    down)         stop_all ;;
    leader)       wait_leader 20 || echo "无 leader" ;;
    status)       status ;;
    stress)       stress "${2:-40}" "${3:-20}" ;;
    soak)         soak "${2:-30}" "${3:-20}" ;;
    kill)         kill "$(pgrep -f "kvRaft -i ${2:?用法: kill <node_id>}" | head -1)" 2>/dev/null && echo "已杀 node$2" ;;
    restart-all)  stop_all; sleep 1; start_all; sleep 8; status ;;
    *)            sed -n '2,20p' "$0"; exit 1 ;;
esac
