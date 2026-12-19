#!/bin/bash
# OpenXDB 三节点 HA 隔离验收 —— 一键复跑脚本
#   ./acceptance.sh                 # 默认：隔离 node-b(202)，全端口
#   TARGET=192.168.100.203 ./acceptance.sh
#   SETTLE=120 ./acceptance.sh      # 延长恢复观察期
#   PROFILE=baseline ./acceptance.sh # 严格校验基线配置：quorum on + P3 四开关全开
# 判据（全部满足才 exit 0）：
#   1) 隔离期多数派写不阻塞      —— 分段计时：阶段首条成功写（含 failover 收敛窗口）< TIMEOUT_WRITE_FIRST（默认 5000ms），
#                                  同阶段后续成功写 < TIMEOUT_WRITE（默认 2000ms）。被正确拒写的不计入耗时判据。
#   2) 少数派写快速失败          —— 耗时 < 1000ms 且错误码含 CLUSTER_MINORITY
#                                  或 REGION_OWNER_UNREACHABLE（ha_write_owner_probe=on 时
#                                  第一跳快判先于分区授权触发，语义同为拒写）
#   3) 隔离期无 PARTIAL_READ     —— 三机日志计数为 0
#   4) 恢复后三机一致            —— count/max(id) 三机相同
#   5) 多数派写入全部可见        —— 三机均命中所有"返回成功"的多数派 id（拒写 id 单独校验不落库）
#   6) 少数派写入不落库          —— 三机均查不到少数派 id
#   7) 无残留隔离规则            —— iptables DROP 计数为 0
#   8) 无孤儿副本登记            —— 三机 SHOW ORPHAN REPLICAS 均为空（v2.6.0 B1 / F-B1c）：
#                                  该账本为内存态，"跑完一轮仍非空"即代表本轮有客户端写成功
#                                  却三机都读不到的行；孤儿非零一律判 FAIL
# 参数：SETTLE=60（隔离后等待秒数） TIMEOUT_WRITE=2000（后续写） TIMEOUT_WRITE_FIRST=5000（阶段首条写，含 failover 收敛）
set -u
cd "$(dirname "$0")" || exit 1
. ./lib.sh

SETTLE=${SETTLE:-60}
TIMEOUT_WRITE=${TIMEOUT_WRITE:-2000}
TIMEOUT_WRITE_FIRST=${TIMEOUT_WRITE_FIRST:-5000}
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

echo "== PRE ORPHAN SCAN $(now_hms)"
# 台账内存态：本轮开跑前应为空。非空说明上一轮残留（进程未重启）或本轮前已有不可见数据，
# 直接判 FAIL，避免把"历史脏账"混进本轮结论。
PRE_ORPHAN=$(orphan_scan)
echo "$PRE_ORPHAN"
if echo "$PRE_ORPHAN" | grep -q 'unsupported:'; then
  fail "存在节点不支持 SHOW ORPHAN REPLICAS（二进制未更新）"
fi
if echo "$PRE_ORPHAN" | grep -q 'entries=[1-9]'; then
  fail "开跑前已存在孤儿副本登记（应为空，数据面脏账未清）"
else
  pass "开跑前三机均无孤儿副本登记"
fi

ID_BASE=$(( $(date +%s) % 10000 * 10 ))
IDS=""
for i in 1 2 3 4 5; do IDS="$IDS $((ID_BASE + i))"; done

# T0/T20 写入按"是否返回成功"分流：成功写必须三机可见，报错写必须三机不可见。
# 旧口径把两者混在同一个 expect=7 集合里，会把"被正确拒写"误判成"数据丢失"。
OK_IDS=""
REJ_IDS=""
# 写耗时采集：OK_MS 记全部成功写（phase:id:ms），OK_FIRST 记每个阶段首条成功写。
# 首条成功写要等 failover 探测 + 路由广播收敛，单独用 TIMEOUT_WRITE_FIRST 守门；
# 其余成功写用 TIMEOUT_WRITE。被正确拒写的条目不计入耗时判据。
OK_MS=""
OK_FIRST=""
WRITE_PHASE="T0"
PHASE_FIRST_OK=0
wr_track() {
  local tbl=$1 id=$2 s e ms out
  s=$(now_ms); out=$(sql "insert into $DB.$tbl(id,v) values($id,'acc');"); e=$(now_ms)
  ms=$((e-s))
  echo "WRITE tbl=$tbl phase=$WRITE_PHASE id=$id ms=$ms out=[$out]"
  if [ -z "$out" ]; then
    OK_IDS="$OK_IDS $id"
    OK_MS="$OK_MS $WRITE_PHASE:$id:$ms"
    if [ "$PHASE_FIRST_OK" -eq 0 ]; then
      OK_FIRST="$OK_FIRST $WRITE_PHASE:$id:$ms"
      PHASE_FIRST_OK=1
    fi
  else
    REJ_IDS="$REJ_IDS $id"
  fi
}
begin_phase() { WRITE_PHASE=$1; PHASE_FIRST_OK=0; }

echo "== ISOLATE $TARGET at $(now_hms)"
left=$(drop_rules "$TARGET")
echo "DROP_RULES_ON_NODE=$left"
ISOLATED_AT=$(date '+%Y-%m-%d %H:%M:%S')
[ "$left" -lt 4 ] 2>/dev/null && fail "隔离规则不足 4 条（实际 $left），隔离不完整"

echo "== T0 majority writes right after isolation"
begin_phase T0
for i in $IDS; do wr_track "$TBL" "$i"; done

echo "== T20 writes after ${SETTLE}s settle"
sleep "$SETTLE"
begin_phase T20
wr_track "$TBL" $((ID_BASE + 11))
wr_track "$TBL" $((ID_BASE + 12))

echo "== MINORITY write from isolated node"
s=$(now_ms)
out=$(sql_on "$TARGET" "insert into $DB.$TBL(id,v) values($((ID_BASE + 99)),'minority');")
e=$(now_ms)
MMS=$((e - s))
echo "MINORITY id=$((ID_BASE + 99)) ms=$MMS out=[$out]"
if [ "$MMS" -lt "$TIMEOUT_MINORITY" ]; then pass "少数派写快速失败 ${MMS}ms"; else fail "少数派写耗时 ${MMS}ms ≥ ${TIMEOUT_MINORITY}ms"; fi
case "$out" in
  *CLUSTER_MINORITY*) pass "少数派写返回 CLUSTER_MINORITY" ;;
  *REGION_OWNER_UNREACHABLE*) pass "少数派写返回 REGION_OWNER_UNREACHABLE（ha_write_owner_probe 快判，语义等同拒写）" ;;
  *) fail "少数派写未返回拒写错误码（CLUSTER_MINORITY / REGION_OWNER_UNREACHABLE 均无）：$out" ;;
esac

echo "== VERIFY majority write latency (first-success vs subsequent)"
echo "WRITE_OK_MS=[$OK_MS]"
echo "WRITE_FIRST_OK=[$OK_FIRST]"
if [ -z "$OK_IDS" ]; then
  fail "隔离期无任何多数派成功写，无法判定写耗时"
fi
for rec in $OK_FIRST; do
  ms=${rec##*:}
  if [ "$ms" -lt "$TIMEOUT_WRITE_FIRST" ]; then
    pass "阶段首条成功写 $rec < ${TIMEOUT_WRITE_FIRST}ms（含 failover 收敛窗口）"
  else
    fail "阶段首条成功写 $rec ≥ ${TIMEOUT_WRITE_FIRST}ms"
  fi
done
for rec in $OK_MS; do
  case " $OK_FIRST " in *" $rec "*) continue ;; esac
  ms=${rec##*:}
  if [ "$ms" -lt "$TIMEOUT_WRITE" ]; then
    pass "多数派后续写 $rec < ${TIMEOUT_WRITE}ms"
  else
    fail "多数派后续写 $rec ≥ ${TIMEOUT_WRITE}ms"
  fi
done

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
# 只有"返回成功"的写才需要三机可见；被正确拒写的 id 单独按"不可落库"校验。
OK_CNT=0
for i in $OK_IDS; do OK_CNT=$((OK_CNT + 1)); done
echo "WRITE_SPLIT ok=$OK_CNT rejected=$(echo $REJ_IDS | wc -w) ok_ids=[$OK_IDS] rejected_ids=[$REJ_IDS]"
if [ "$OK_CNT" -eq 0 ]; then
  fail "隔离期无成功多数派写入，无法校验数据可见性"
else
  # shellcheck disable=SC2086  # 故意不加引号：折叠多余空格后再拼逗号列表
  ALL_IDS=$(echo $OK_IDS | tr ' ' ',')
  for pair in "A:$NODE_A" "B:$NODE_B" "C:$NODE_C"; do
    tag=${pair%%:*}; ip=${pair#*:}
    c=$(sql_on "$ip" "select count(*) from $DB.$TBL where id in ($ALL_IDS);")
    echo "MAJORITY_IDS $tag=[$c] expect=$OK_CNT"
    [ "$c" = "$OK_CNT" ] && pass "多数派写入在 $tag 可见" || fail "多数派写入在 $tag 缺失（$c/$OK_CNT）"
  done
fi

echo "== VERIFY rejected ids absent on all nodes"
REJ_CNT=$(echo $REJ_IDS | wc -w)
if [ "$REJ_CNT" -gt 0 ]; then
  # shellcheck disable=SC2086  # 同上
  REJ_LIST=$(echo $REJ_IDS | tr ' ' ',')
  for pair in "A:$NODE_A" "B:$NODE_B" "C:$NODE_C"; do
    tag=${pair%%:*}; ip=${pair#*:}
    c=$(sql_on "$ip" "select count(*) from $DB.$TBL where id in ($REJ_LIST);")
    echo "REJECTED_IDS $tag=[$c] expect=0"
    [ "$c" = "0" ] && pass "拒写未落库 $tag" || fail "拒写仍落库 $tag（$c/$REJ_CNT）"
  done
else
  echo "REJECTED_IDS 无（隔离期没有拒写记录）"
fi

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

echo "== POST ORPHAN SCAN $(now_hms)（恢复 15s 后复查：有登记即代表不可见数据）"
POST_ORPHAN=$(orphan_scan)
echo "$POST_ORPHAN"
if echo "$POST_ORPHAN" | grep -q 'unsupported:'; then
  fail "存在节点不支持 SHOW ORPHAN REPLICAS（二进制未更新）"
fi
if echo "$POST_ORPHAN" | grep -q 'entries=[1-9]'; then
  fail "恢复后仍存在孤儿副本登记：客户端写成功但三机不可见的行尚未收敛（B1）"
else
  pass "恢复后三机孤儿副本台账已收敛为空"
fi

echo "== RESULT fails=$FAILS log=$LOG"
if [ "$FAILS" -eq 0 ]; then echo "ACCEPTANCE PASS"; exit 0; else echo "ACCEPTANCE FAIL"; exit 1; fi
