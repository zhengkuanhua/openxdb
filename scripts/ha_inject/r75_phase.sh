#!/bin/bash
# v2.6.0 R7-5 开关 A/B 量化执行器（在 node-a 上跑）
#   ./r75_phase.sh off A_off    # 两开关关：baseline 口径对照组（历史行为）
#   ./r75_phase.sh on  B_on     # 两开关开：R7-5 收敛口径
# 说明：两个开关都是运行时生效（configSpec.apply，非 persistOnly），
#       但用 SET PERSIST 保证节点重启后仍保持本次口径；
#       写完立刻回读 show config 核对，再跑 baseline profile 的 acceptance.sh。
set -u
cd "$(dirname "$0")" || exit 1
. ./lib.sh

TURN=${1:-on}
TAG=${2:-run}
case "$TURN" in on|off) ;; *) echo "usage: $0 {on|off} [tag]"; exit 1 ;; esac

TS=$(date +%Y%m%d_%H%M%S)
LOG=$LOGDIR/r75_${TAG}_$TS.log
exec > >(tee -a "$LOG") 2>&1

echo "== R7-5 PHASE tag=$TAG turn=$TURN at $(now_hms) log=$LOG"
for ip in $NODES; do
  for k in ha_failover_nothold_backoff ha_write_owner_probe; do
    out=$(sql_on "$ip" "set persist $k = $TURN;")
    echo "SET $ip $k=$TURN out=[$out]"
  done
done

echo "== VERIFY CONFIG (expect both keys = $TURN)"
cfg_bad=0
for ip in $NODES; do
  cfg=$(sql_on "$ip" "show config;" 2>/dev/null)
  for k in ha_failover_nothold_backoff ha_write_owner_probe; do
    v=$(printf '%s\n' "$cfg" | awk -v k="$k" '$1==k {print $2; exit}')
    [ "$v" != "$TURN" ] && echo "SWITCH_MISS $ip $k=${v:-<absent>} want=$TURN" && cfg_bad=$((cfg_bad + 1))
  done
done
if [ "$cfg_bad" -ne 0 ]; then
  echo "PHASE_ABORT switch state not applied ($cfg_bad key(s))"
  exit 2
fi
echo "SWITCH_OK all nodes ha_failover_nothold_backoff=$TURN ha_write_owner_probe=$TURN"

echo "== BASELINE CONFIG SNAPSHOT"
show_baseline_config

echo "== ACCEPTANCE BEGIN $(now_hms)"
PROFILE=baseline SETTLE=${SETTLE:-60} ./acceptance.sh
rc=$?
echo "ACCEPTANCE_RC=$rc"
echo "== R7-5 PHASE END tag=$TAG rc=$rc at $(now_hms)"
exit "$rc"
