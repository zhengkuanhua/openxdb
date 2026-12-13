#!/bin/bash
# OpenXDB 三节点 HA 隔离验收 —— 一键复跑脚本
#   ./acceptance.sh                 # 默认：隔离 node-b(202)，全端口
#   TARGET=192.168.100.203 ./acceptance.sh
#   SETTLE=120 ./acceptance.sh      # 延长恢复观察期
#   PROFILE=baseline ./acceptance.sh # 严格校验基线配置：quorum on + P3 四开关全开
# 判据（全部满足才 exit 0）：
#   1) 隔离期多数派写不阻塞      —— 单条写耗时 < 2000ms
#   2) 少数派写快速失败          —— 耗时 < 1000ms 且错误码含 CLUSTER_MINORITY
#   3) 隔离期无 PARTIAL_READ     —— 三机日志计数为 0
#   4) 恢复后三机一致            —— count/max(id) 三机相同
#   5) 多数派写入全部可见        —— 三机均命中所有多数派 id
#   6) 少数派写入不落库          —— 三机均查不到少数派 id
#   7) 无残留隔离规则            —— iptables DROP 计数为 0
# 参数：SETTLE=60（隔离后等待秒数） TIMEOUT_WRITE=2000
set -u
cd "$(dirname "$0")" || exit 1
. ./lib.sh

SETTLE=${SETTLE:-60}
TIMEOUT_WRITE=${TIMEOUT_WRITE:-2000}
TIMEOUT_MINORITY=${TIMEOUT_MINORITY:-1000}
TS=$(date +%Y%m%d_%H%M%S)
LOG=$LOGDIR/acceptance_$TS.log
exec > >(tee -a "$LOG") 2>&1

FAILS=0
pass() { echo "PASS  $*"; }
fail() { echo "FAIL  $*"; FAILS=$((FAILS + 1)); }

cleanup() {
  echo "== CLEANUP at $(now_hms)"
  clear_rules "$TARGET" >/dev/null 2>&1
  echo "CLEANUP_DONE"
}
trap cleanup EXIT INT TERM

echo "== ENV nodes=[$NODES] target=$TARGET ports=[$PORTS $EXTRA_PORTS] settle=${SETTLE}s"
echo "== CLIENT a=$M_BIN_A b=$M_BIN_B c=$M_BIN_C"
echo "== BASELINE CONFIG"
show_baseline_config
echo "== PROFILE CHECK (PROFILE=${PROFILE:-auto})"
if ! check_profile; then fail "基线配置不符合 PROFILE=baseline 口径"; fi

echo "== PRE $(now_hms)"
sql "select count(*),max(id) from $DB.$TBL;"
sql "show nodes;"

ID_BASE=$(( $(date +%s) % 10000 * 10 ))
IDS=""
for i in 1 2 3 4 5; do IDS="$IDS $((ID_BASE + i))"; done

echo "== ISOLATE $TARGET at $(now_hms)"
left=$(drop_rules "$TARGET")
echo "DROP_RULES_ON_NODE=$left"
ISOLATED_AT=$(date '+%Y-%m-%d %H:%M:%S')
[ "$left" -lt 4 ] 2>/dev/null && fail "隔离规则不足 4 条（实际 $left），隔离不完整"

echo "== T0 majority writes right after isolation"
for i in $IDS; do wr "$TBL" "$i"; done

echo "== T20 writes after ${SETTLE}s settle"
sleep "$SETTLE"
wr "$TBL" $((ID_BASE + 11))
wr "$TBL" $((ID_BASE + 12))

echo "== MINORITY write from isolated node"
s=$(now_ms)
out=$(sql_on "$TARGET" "insert into $DB.$TBL(id,v) values($((ID_BASE + 99)),'minority');")
e=$(now_ms)
MMS=$((e - s))
echo "MINORITY id=$((ID_BASE + 99)) ms=$MMS out=[$out]"
if [ "$MMS" -lt "$TIMEOUT_MINORITY" ]; then pass "少数派写快速失败 ${MMS}ms"; else fail "少数派写耗时 ${MMS}ms ≥ ${TIMEOUT_MINORITY}ms"; fi
case "$out" in
  *CLUSTER_MINORITY*) pass "少数派写返回 CLUSTER_MINORITY" ;;
  *) fail "少数派写未返回 CLUSTER_MINORITY：$out" ;;
esac

echo "== RELEASE at $(now_hms)"
clear_rules "$TARGET" >/dev/null 2>&1
sleep 15

echo "== POST nodes $(now_hms)"
sql "show nodes;"

echo "== VERIFY three-node consistency"
V_A=$(sql_on "$NODE_A" "select count(*),max(id) from $DB.$TBL where id > 0;")
V_B=$(sql_on "$NODE_B" "select count(*),max(id) from $DB.$TBL where id > 0;")
V_C=$(sql_on "$NODE_C" "select count(*),max(id) from $DB.$TBL where id > 0;")
echo "VERIFY nodes cnt/max: A=[$V_A] B=[$V_B] C=[$V_C]"
if [ "$V_A" = "$V_B" ] && [ "$V_B" = "$V_C" ]; then pass "三机 count/max 一致"; else fail "三机 count/max 不一致"; fi

echo "== VERIFY majority ids present on all nodes"
# shellcheck disable=SC2086  # 故意不加引号：折叠多余空格后再拼逗号列表
ALL_IDS=$(echo $IDS $((ID_BASE + 11)) $((ID_BASE + 12)) | tr ' ' ',')
for pair in "A:$NODE_A" "B:$NODE_B" "C:$NODE_C"; do
  tag=${pair%%:*}; ip=${pair#*:}
  c=$(sql_on "$ip" "select count(*) from $DB.$TBL where id in ($ALL_IDS);")
  echo "MAJORITY_IDS $tag=[$c] expect=7"
  [ "$c" = "7" ] && pass "多数派写入在 $tag 可见" || fail "多数派写入在 $tag 缺失（$c/7）"
done

echo "== VERIFY minority id absent"
for pair in "A:$NODE_A" "B:$NODE_B" "C:$NODE_C"; do
  tag=${pair%%:*}; ip=${pair#*:}
  c=$(sql_on "$ip" "select count(*) from $DB.$TBL where id = $((ID_BASE + 99));")
  echo "MINORITY_ID $tag=[$c] expect=0"
  [ "$c" = "0" ] && pass "少数派写入未落库 $tag" || fail "少数派写入出现在 $tag 上"
done

echo "== LOG STATS since $ISOLATED_AT"
STATS=$(log_stats "$ISOLATED_AT")
echo "$STATS"
if echo "$STATS" | grep -q 'partial_read=[1-9]'; then fail "隔离期出现 PARTIAL_READ"; else pass "隔离期无 PARTIAL_READ"; fi

echo "== RESIDUAL RULES"
LEFT=$(clear_rules "$TARGET")
echo "DROP_RULES_LEFT=$LEFT"
[ "$LEFT" = "0" ] && pass "无残留隔离规则" || fail "残留 DROP 规则 $LEFT 条"

echo "== RESULT fails=$FAILS log=$LOG"
if [ "$FAILS" -eq 0 ]; then echo "ACCEPTANCE PASS"; exit 0; else echo "ACCEPTANCE FAIL"; exit 1; fi
