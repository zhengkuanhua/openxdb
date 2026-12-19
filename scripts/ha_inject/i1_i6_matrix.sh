#!/bin/bash
# OpenXDB v2.6.0 I1~I6 真机故障注入矩阵（三节点 201/202/203）
# 用法：在 node-a(201) 上执行  bash i1_i6_matrix.sh
# 判据全部基于黑盒数据行为（成功返回的写是否丢失、多数据视图是否一致、SQL 是否挂死）
set -u
HERE=$(cd "$(dirname "$0")" && pwd)
# shellcheck source=/dev/null
source "$HERE/lib.sh"

export NODES="192.168.100.201 192.168.100.202 192.168.100.203"
export TARGET=192.168.100.203
N1=192.168.100.201; N2=192.168.100.202; N3=192.168.100.203
BASE=${BASE:-}   # 留空则按集群当前 max(id) 自动推导，保证可重复跑而不撞已有主键
RUNLOG=${RUNLOG:-/root/i1_i6_$(date +%Y%m%d_%H%M%S).log}
PASS=0; FAIL=0; FAILS=""

say() { echo "$@" | tee -a "$RUNLOG"; }
ok()  { PASS=$((PASS+1)); say "PASS  $1"; }
ng()  { FAIL=$((FAIL+1)); FAILS="$FAILS;$1"; say "FAIL  $1"; }

# ---- 工具 ----
wait_nodes_up() { # $1=超时秒
  local t=${1:-120} i=0 up
  while [ "$i" -lt "$t" ]; do
    up=$(sql "show nodes;" 2>/dev/null | grep -c 'DATA[[:space:]]\+UP')
    [ "$up" -ge 3 ] && return 0
    sleep 3; i=$((i+3))
  done
  return 1
}

id_exists_on() { # $1=ip $2=id
  local r bin
  bin=$(mysql_bin_on "$1")
  r=$(ssh $SSH_OPTS root@"$1" "$bin -h127.0.0.1 -P$SQL_PORT -uroot -N -e 'select count(*) from p3ctl.t1 where id=$2'" 2>/dev/null)
  [ "$r" = "1" ]
}

count_on() { # $1=ip
  local bin
  bin=$(mysql_bin_on "$1")
  ssh $SSH_OPTS root@"$1" "$bin -h127.0.0.1 -P$SQL_PORT -uroot -N -e 'select count(*) from p3ctl.t1'" 2>/dev/null
}

max_on() { # $1=ip
  local bin
  bin=$(mysql_bin_on "$1")
  ssh $SSH_OPTS root@"$1" "$bin -h127.0.0.1 -P$SQL_PORT -uroot -N -e 'select max(id) from p3ctl.t1'" 2>/dev/null
}

kill_node() { # $1=ip
  ssh $SSH_OPTS root@"$1" 'systemctl kill -s SIGKILL openxdb 2>/dev/null || pkill -9 -f "/usr/local/bin/openxdb"' >/dev/null 2>&1
}

start_node() { # $1=ip
  ssh $SSH_OPTS root@"$1" 'systemctl start openxdb' >/dev/null 2>&1
}

node_active() { # $1=ip
  ssh $SSH_OPTS root@"$1" 'systemctl is-active openxdb' 2>/dev/null
}

jcount() { # $1=ip $2=匹配串 $3=since
  ssh $SSH_OPTS root@"$1" "journalctl -u openxdb --since '$3' --no-pager 2>/dev/null | grep -c '$2'" 2>/dev/null | tr -d ' '
}

# 并发写：在 node-a 本地跑 4 个 worker，写入成功 id 落 /root/i1_ok_<tag>.txt
start_writers() { # $1=起始 id $2=并发数 $3=每线程条数 $4=tag
  local s=$1 w=$2 n=$3 tag=$4 i
  rm -f /root/i1_ok_"$tag".txt; touch /root/i1_ok_"$tag".txt
  cat > /root/i1_worker.sh <<'EOS'
#!/bin/bash
M=/opt/mysql/mysql5.7/bin/mysql
start=$1; n=$2; out=$3
end=$((start+n-1))
for i in $(seq "$start" "$end"); do
  if $M -h127.0.0.1 -P3307 -uroot -N -e "insert into p3ctl.t1(id,v) values($i,'inj');" >/dev/null 2>&1; then
    echo "$i" >> "$out"
  fi
  sleep 0.02
done
EOS
  chmod +x /root/i1_worker.sh
  i=0
  while [ "$i" -lt "$w" ]; do
    nohup bash /root/i1_worker.sh $((s + i * n)) "$n" /root/i1_ok_"$tag".txt >/dev/null 2>&1 &
    i=$((i+1))
  done
  say "WRITERS tag=$tag start=$s workers=$w per=$n range=$s..$((s + w * n - 1))"
}

# 校验成功写不丢：$1=tag
verify_no_loss() { # 要求 202 与 203 两端都存在
  local tag=$1 total=0 lost=0 only1=0 id
  total=$(wc -l < /root/i1_ok_"$tag".txt 2>/dev/null | tr -d ' ')
  total=${total:-0}
  for id in $(cat /root/i1_ok_"$tag".txt 2>/dev/null); do
    if id_exists_on "$N2" "$id"; then
      if ! id_exists_on "$N3" "$id"; then only1=$((only1+1)); fi
    else
      if id_exists_on "$N3" "$id"; then only1=$((only1+1)); else lost=$((lost+1)); fi
    fi
  done
  echo "VERIFY tag=$tag acked=$total lost=$lost majority_single_side=$only1"
  echo "$total $lost $only1"
}

cleanup_all() {
  for h in "$N1" "$N2" "$N3"; do
    bash "$HERE/isolation.sh" release "$h" >/dev/null 2>&1
  done
}

trap 'cleanup_all; say "TRAP_CLEANUP_DONE"' EXIT

say "=== I1~I6 真机故障注入矩阵 start $(date '+%F %T') ==="
say "=== 前置：清理残留隔离规则 + 等三机 UP ==="
cleanup_all
sleep 3
if wait_nodes_up 120; then ok "前置 三机 DATA UP"; else ng "前置 三机未全部 UP"; fi
say "PRECHECK count: $N1=$(count_on $N1) $N2=$(count_on $N2) $N3=$(count_on $N3)"
say "PRECHECK max: $N1=$(max_on $N1) $N2=$(max_on $N2) $N3=$(max_on $N3)"

# ---- 注入 ID 基址：默认按当前 max(id) 上取整到 10 万网格，避免重复执行撞主键 ----
if [ -z "${BASE:-}" ]; then
  mx=$(max_on "$N1" | tr -dc '0-9')
  mx=${mx:-0}
  BASE=$(( (mx / 100000 + 1) * 100000 ))
  say "BASE 自动推导=$BASE（集群 max(id)=$mx，注入区间 [BASE, BASE+40000) 与历史数据不重叠）"
else
  say "BASE 使用外部指定=$BASE"
fi

# ================= I1：owner/写入节点在 append 后、副本 ack 前被杀 =================
say ""
say "== I1 owner 进程在在途写期间被 SIGKILL（append 后 ack 前）=="
start_writers $BASE 4 60 i1
sleep 3
act_before=$(node_active "$N1")
kill_node "$N1"
say "I1 kill -9 $N1 (was=$act_before) at $(now_hms)"
sleep 12
say "I1 acked_so_far=$(wc -l < /root/i1_ok_i1.txt 2>/dev/null | tr -d ' ')"
start_node "$N1"
if wait_nodes_up 150; then ok "I1 三机恢复 UP"; else ng "I1 三机未恢复 UP"; fi
sleep 10
read -r t1 l1 o1 <<< "$(verify_no_loss i1 | tail -1)"
if [ "${t1:-0}" -gt 0 ] && [ "${l1:-1}" -eq 0 ]; then
  ok "I1 已确认写零丢失 acked=$t1 lost=0 单边可见=$o1"
elif [ "${t1:-0}" -eq 0 ]; then
  ng "I1 无可核对样本：击杀窗口内无写入成功（acked=0），本项未获得有效证据"
else
  ng "I1 已确认写丢失 lost=${l1:-?}/acked=${t1:-?} 单边可见=${o1:-?}"
fi

# ================= I2：quorum ack 之后、客户端回复之前被杀 =================
say ""
say "== I2 副本多数派已 ack、回复前 owner 被杀（高并发窗口内击杀 node-b）=="
start_writers $((BASE + 5000)) 4 60 i2
sleep 2
kill_node "$N2"
say "I2 kill -9 $N2 at $(now_hms)"
sleep 12
start_node "$N2"
if wait_nodes_up 150; then ok "I2 三机恢复 UP"; else ng "I2 三机未恢复 UP"; fi
sleep 10
read -r t2 l2 o2 <<< "$(verify_no_loss i2 | tail -1)"
if [ "${t2:-0}" -gt 0 ] && [ "${l2:-1}" -eq 0 ]; then
  ok "I2 已确认写零丢失 acked=$t2 lost=0 单边可见=$o2"
elif [ "${t2:-0}" -eq 0 ]; then
  ng "I2 无可核对样本：击杀窗口内无写入成功（acked=0），本项未获得有效证据"
else
  ng "I2 已确认写丢失 lost=${l2:-?}/acked=${t2:-?} 单边可见=${o2:-?}"
fi

# ================= I3：2:1 分区，隔离 node-c，多数派可写 / 少数派快速失败 =================
say ""
say "== I3 2:1 网络分区：隔离 $N3 =="
bash "$HERE/isolation.sh" isolate "$N3" >/dev/null 2>&1
sleep 20
ID_MAJ=$((BASE + 20000))
MAJ_ACCEPTED=0
s=$(now_ms); out=$(sql "insert into p3ctl.t1(id,v) values($ID_MAJ,'maj');"); e=$(now_ms)
ms=$((e - s))
say "I3 majority_write id=$ID_MAJ ms=$ms out=[$out]"
if [ -z "$out" ]; then ok "I3 多数派写成功 ${ms}ms"; MAJ_ACCEPTED=1; else ng "I3 多数派写失败 out=[$out]"; fi
if [ "$ms" -lt 5000 ]; then ok "I3 多数派写耗时 ${ms}ms < 5000ms"; else ng "I3 多数派写耗时 ${ms}ms 超门限"; fi
ID_MIN=$((BASE + 20001))
s=$(now_ms); out=$(sql_on "$N3" "insert into p3ctl.t1(id,v) values($ID_MIN,'min');"); e=$(now_ms)
ms=$((e - s))
say "I3 minority_write id=$ID_MIN ms=$ms out=[$out]"
if printf '%s' "$out" | grep -q 'CLUSTER_MINORITY'; then
  ok "I3 少数派写快速失败 CLUSTER_MINORITY ${ms}ms"
  if [ "$ms" -lt 3000 ]; then ok "I3 少数派失败耗时 ${ms}ms < 3000ms"; else ng "I3 少数派失败耗时 ${ms}ms 超门限"; fi
else
  ng "I3 少数派未按 CLUSTER_MINORITY 失败 out=[$out]"
fi
if id_exists_on "$N3" "$ID_MIN"; then ng "I3 少数派被拒写仍落库"; else ok "I3 少数派被拒写未落库"; fi
pr=$(jcount "$N1" 'PARTIAL_READ' "$(date -d '10 minutes ago' '+%F %T')")
say "I3 node-a PARTIAL_READ 近10分钟=$pr"
if [ "${pr:-0}" -eq 0 ]; then ok "I3 隔离期无 PARTIAL_READ"; else ng "I3 隔离期出现 PARTIAL_READ=$pr"; fi

# ================= I4：分区恢复后未确认尾部不产生幻影行 =================
say ""
say "== I4 分区恢复：释放 $N3，核对驳回写不出现、数据收敛 =="
bash "$HERE/isolation.sh" release "$N3" >/dev/null 2>&1
if wait_nodes_up 150; then ok "I4 三机恢复 UP"; else ng "I4 三机未恢复 UP"; fi
sleep 20
if id_exists_on "$N3" "$ID_MIN"; then ng "I4 恢复后少数派被拒写出现（幻影行）"; else ok "I4 恢复后被拒写未出现"; fi
if [ "${MAJ_ACCEPTED:-0}" = "1" ]; then
  # 分区释放后副本异步追平，给最多 60s 收敛再判"是否复制到全集群"，避免把复制延迟误判成丢副本
  maj_vis=0
  for w in $(seq 1 20); do
    if id_exists_on "$N2" "$ID_MAJ" && id_exists_on "$N3" "$ID_MAJ"; then maj_vis=1; break; fi
    sleep 3
  done
  if [ "$maj_vis" = "1" ]; then
    ok "I4 被接受写已复制到全集群（id=$ID_MAJ）"
  else
    ng "I4 被接受写未复制到全集群（id=$ID_MAJ 60s 内未三机可见）"
  fi
else
  say "I4 SKIP 多数派写在 I3 阶段即被拒，没有被接受的写可核对（避免连带误判）"
fi
say "I4 counts: $N1=$(count_on $N1) $N2=$(count_on $N2) $N3=$(count_on $N3)"

# ================= I5：归属变更目标卡住（DROP 但不杀进程）=================
say ""
say "== I5 改判目标卡住：DROP $N3 全端口但保留进程 =="
bash "$HERE/isolation.sh" isolate "$N3" >/dev/null 2>&1
sleep 3
stuck_active=$(node_active "$N3")
say "I5 $N3 进程状态=$stuck_active（应 active，卡在网络上）"
worst=0; bad=0
for i in 1 2 3 4 5; do
  s=$(now_ms)
  out=$(sql "select count(*) from p3ctl.t1 where id=$ID_MAJ;" 2>&1)
  e=$(now_ms); d=$((e - s))
  [ "$d" -gt "$worst" ] && worst=$d
  printf '%s' "$out" | grep -qi 'timeout\|deadline\|ERROR' && bad=$((bad+1))
  say "I5 probe#$i ms=$d out=[$out]"
done
if [ "$worst" -lt 10000 ]; then ok "I5 目标卡住下 SQL 不挂死 worst=${worst}ms"; else ng "I5 SQL 挂死 worst=${worst}ms"; fi
heal_before=$(jcount "$N1" 'route view heal' "$(date -d '5 minutes ago' '+%F %T')")
W5=$(date -d '30 seconds ago' '+%F %T')
sleep 30
heal_after=$(jcount "$N1" 'route view heal' "$W5")
inc=${heal_after:-0}
say "I5 node-a route view heal 增量=$inc / 30s"
if [ "$inc" -lt 3000 ]; then ok "I5 无日志风暴（30s 增量 ${inc} < 3000）"; else ng "I5 日志风暴（30s 增量 ${inc}）"; fi
bash "$HERE/isolation.sh" release "$N3" >/dev/null 2>&1
if wait_nodes_up 150; then ok "I5 三机恢复 UP"; else ng "I5 三机未恢复 UP"; fi
sleep 15
if id_exists_on "$N1" 999305; then ok "I5 恢复后既有数据仍可读"; else ng "I5 恢复后既有数据不可读"; fi

# ================= I6：连续三次 owner 轮转 =================
say ""
say "== I6 连续三次轮转：依次隔离/释放 $N3 → $N2 → $N1 =="
seq_id=$((BASE + 30000))
round=0
for victim in "$N3" "$N2" "$N1"; do
  round=$((round + 1))
  bash "$HERE/isolation.sh" isolate "$victim" >/dev/null 2>&1
  sleep 22
  seq_id=$((seq_id + 1))
  s=$(now_ms)
  if [ "$victim" = "$N1" ]; then
    # 入口节点被隔离时，走仍存活的多数派节点写入（$N2 或 $N3）
    out=$(sql_on "$N2" "insert into p3ctl.t1(id,v) values($seq_id,'rot');")
  else
    out=$(sql "insert into p3ctl.t1(id,v) values($seq_id,'rot');")
  fi
  e=$(now_ms); ms=$((e - s))
  say "I6 round$round victim=$victim write id=$seq_id ms=$ms out=[$out]"
  if [ -z "$out" ]; then
    ok "I6 第${round}次轮转写入成功 ${ms}ms"
    w_ok=1
  else
    ng "I6 第${round}次轮转写入失败 victim=$victim out=[$out]"
    w_ok=0
  fi
  bash "$HERE/isolation.sh" release "$victim" >/dev/null 2>&1
  if wait_nodes_up 180; then ok "I6 第${round}次轮转三机恢复 UP"; else ng "I6 第${round}次轮转未恢复 UP"; fi
  # 复制追平窗口：分区释放后异步补副本，给最多 90s 收敛再核对（否则会把"复制延迟"误判成"写丢失"）
  vis=0
  for w in $(seq 1 30); do
    if id_exists_on "$N1" "$seq_id" && id_exists_on "$N2" "$seq_id" && id_exists_on "$N3" "$seq_id"; then vis=1; break; fi
    sleep 3
  done
  sleep 5
  c1=$(count_on "$N1"); c2=$(count_on "$N2"); c3=$(count_on "$N3")
  say "I6 round$round counts: $c1 / $c2 / $c3"
  if [ "$c1" = "$c2" ] && [ "$c2" = "$c3" ]; then
    ok "I6 第${round}次轮转后三机 count 一致=$c1"
  else
    ng "I6 第${round}次轮转后三机 count 不一致 $c1/$c2/$c3"
  fi
  if [ "$w_ok" = "1" ]; then
    if id_exists_on "$N1" "$seq_id" && id_exists_on "$N2" "$seq_id" && id_exists_on "$N3" "$seq_id"; then
      ok "I6 第${round}次轮转写入全集群可见"
    else
      ng "I6 第${round}次轮转写入未全集群可见"
    fi
  else
    say "I6 第${round}次轮转 SKIP 可见性核对（本轮写入未成功，无有效样本）"
  fi
done

# ---- 收尾 ----
say ""
say "=== 收尾：释放全部隔离 + 三机一致性 ==="
cleanup_all
sleep 5
if wait_nodes_up 150; then ok "收尾 三机 DATA UP"; else ng "收尾 三机未全部 UP"; fi
left=0
for h in "$N1" "$N2" "$N3"; do
  c=$(iso_drop_count "$h")
  say "ISO_DROP_PORT_RULES $h=$c"
  left=$((left + ${c:-0}))
done
if [ "$left" -eq 0 ]; then ok "收尾 无残留隔离规则"; else ng "收尾 残留隔离规则=$left"; fi
fc1=$(count_on "$N1"); fc2=$(count_on "$N2"); fc3=$(count_on "$N3")
fm1=$(max_on "$N1"); fm2=$(max_on "$N2"); fm3=$(max_on "$N3")
say "FINAL count: $fc1 / $fc2 / $fc3"
say "FINAL max: $fm1 / $fm2 / $fm3"
if [ "$fc1" = "$fc2" ] && [ "$fc2" = "$fc3" ] && [ "$fm1" = "$fm2" ] && [ "$fm2" = "$fm3" ]; then
  ok "收尾 三机数据完全一致"
else
  ng "收尾 三机数据不一致"
fi

say ""
say "=== RESULT PASS=$PASS FAIL=$FAIL fails=[$FAILS] log=$RUNLOG ==="
if [ "$FAIL" -eq 0 ]; then echo "I1_I6_MATRIX PASS"; else echo "I1_I6_MATRIX FAIL"; fi
