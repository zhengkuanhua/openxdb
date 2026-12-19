#!/bin/bash
# OpenXDB 三节点 HA 隔离验收 —— 公共环境与工具函数
# 用法：source lib.sh
# 可用环境变量覆盖：NODES / TARGET / SQL_PORT / CLUSTER_PORT / HEARTBEAT_PORT / EXTRA_PORTS
#                  / SSH_OPTS / DB / TBL / LOGDIR

# ---- 拓扑（默认 2026-12 三机验证场口径）----
NODES=${NODES:-"192.168.100.201 192.168.100.202 192.168.100.203"}
TARGET=${TARGET:-192.168.100.202}          # 被隔离节点，默认 node-b
NODE_A=$(echo "$NODES" | awk '{print $1}')
NODE_B=$(echo "$NODES" | awk '{print $2}')
NODE_C=$(echo "$NODES" | awk '{print $3}')

# ---- 隔离端口：少一个都拦不干净 ----
# 7788 心跳/元数据  7789 复制/路由  7791 集群协议  3307 SQL
SQL_PORT=${SQL_PORT:-3307}
CLUSTER_PORT=${CLUSTER_PORT:-7791}
HEARTBEAT_PORT=${HEARTBEAT_PORT:-7788}
REPL_PORT=${REPL_PORT:-7789}
PORTS=${PORTS:-"$HEARTBEAT_PORT $REPL_PORT $CLUSTER_PORT $SQL_PORT"}
EXTRA_PORTS=${EXTRA_PORTS:-}

SSH_OPTS=${SSH_OPTS:-"-o BatchMode=yes -o ConnectTimeout=6"}
DB=${DB:-p3ctl}
TBL=${TBL:-t1}
LOGDIR=${LOGDIR:-/root}
SVC=${SVC:-openxdb}

# ---- 时间工具 ----
now_ms() { echo $(( $(date +%s%N) / 1000000 )); }
now_hms() { date '+%T'; }

# ---- 各节点 mysql 客户端路径不一致，逐个探测 ----
mysql_bin_for() {
  local ip=$1
  local b
  b=$(ssh $SSH_OPTS root@"$ip" 'command -v mysql 2>/dev/null || ls /opt/mysql/mysql5.7/bin/mysql /usr/local/bin/mysql /usr/bin/mysql 2>/dev/null | head -1' 2>/dev/null)
  [ -z "$b" ] && b=/opt/mysql/mysql5.7/bin/mysql
  echo "$b"
}
M_BIN_A=$(mysql_bin_for "$NODE_A")
M_BIN_B=$(mysql_bin_for "$NODE_B")
M_BIN_C=$(mysql_bin_for "$NODE_C")

mysql_bin_on() {
  case "$1" in
    "$NODE_A") echo "$M_BIN_A" ;;
    "$NODE_B") echo "$M_BIN_B" ;;
    "$NODE_C") echo "$M_BIN_C" ;;
    *) echo /opt/mysql/mysql5.7/bin/mysql ;;
  esac
}

# 在本机 node-a 上执行 SQL（默认入口）
sql() { ssh $SSH_OPTS root@"$NODE_A" "$M_BIN_A -h127.0.0.1 -P$SQL_PORT -uroot -N -e \"$1\"" 2>&1; }

# 在指定节点上执行 SQL（本机 127.0.0.1 入口，绕开网络视图）
sql_on() {
  local ip=$1 sqltext=$2 bin
  bin=$(mysql_bin_on "$ip")
  ssh $SSH_OPTS root@"$ip" "$bin -h127.0.0.1 -P$SQL_PORT -uroot -N -e \"$sqltext\"" 2>&1
}

# 统一的串行写（返回耗时 ms 与输出）
wr() {
  local tbl=$1 id=$2 s e out
  s=$(now_ms); out=$(sql "insert into $DB.$tbl(id,v) values($id,'acc');"); e=$(now_ms)
  echo "WRITE tbl=$tbl id=$id ms=$((e-s)) out=[$out]"
}

# ---- 隔离规则：双向 DROP，排除 lo，避免把本机回环端口一起拦死 ----
# iso_drop_count：只统计"本验收端口"的 DROP 规则条数。
# 不能直接用 `iptables -S | grep -c DROP`：宿主机可能自带与本验收无关的 DROP
# 规则（真机 20261218 在 203 上计到 Docker 的 DOCKER-ISOLATION-STAGE-2 两条），
# 导致"残留规则=0"判据永久误判。这里只匹配 --dport <验收端口> 的规则，
# 与 isolation.sh 关心的口径对齐。
iso_drop_count() {
  local ip=$1 list c=0 p
  list=$(ssh $SSH_OPTS root@"$ip" 'iptables -S' 2>/dev/null | grep DROP || true)
  for p in $PORTS $EXTRA_PORTS; do
    c=$((c + $(printf '%s\n' "$list" | grep -c -- "--dport $p " || true)))
  done
  echo "$c"
}

drop_rules() {
  local ip=$1 extra=""
  [ -n "$EXTRA_PORTS" ] && extra=$EXTRA_PORTS
  ssh $SSH_OPTS root@"$ip" "for p in $PORTS $extra; do \
      iptables -C INPUT ! -i lo -p tcp --dport \$p -j DROP 2>/dev/null || iptables -I INPUT ! -i lo -p tcp --dport \$p -j DROP; \
      iptables -C OUTPUT ! -o lo -p tcp --dport \$p -j DROP 2>/dev/null || iptables -I OUTPUT ! -o lo -p tcp --dport \$p -j DROP; \
    done" >/dev/null 2>&1
  iso_drop_count "$ip"
}

# 清规则做成多轮删除，保证重复执行/半途失败后仍能回到干净状态
clear_rules() {
  local ip=$1 extra=""
  [ -n "$EXTRA_PORTS" ] && extra=$EXTRA_PORTS
  ssh $SSH_OPTS root@"$ip" "for i in 1 2 3; do for p in $PORTS $extra; do \
      iptables -D INPUT ! -i lo -p tcp --dport \$p -j DROP 2>/dev/null; \
      iptables -D OUTPUT ! -o lo -p tcp --dport \$p -j DROP 2>/dev/null; \
    done; done" >/dev/null 2>&1
  iso_drop_count "$ip"
}

# ---- 基线配置读取（验收基线：quorum on + P3 四开关全开；R7-5 两开关单列观测）----
show_baseline_config() {
  local ip
  for ip in $NODES; do
    echo "CONFIG $ip $(sql_on "$ip" "show config;" | grep -E 'ha_quorum_enabled|ha_election_prevote|ha_election_priority|ha_owner_lease_self_demote|ha_fence_hardening|ha_failover_nothold_backoff|ha_write_owner_probe' | tr '\n' ' ')"
  done
}

# ---- 日志统计（隔离窗口内）----
# R7-5 双口径：ha_failover_nothold_backoff=on 时明细日志按 60s 汇总，
#   notheld        = 实际放行的明细日志条数（会被退避压低，不能当真实尝试数）
#   notheld_sup    = 被抑制条数之和（日志内 `suppressed N similar skips`）
#   notheld_real   = notheld + notheld_sup（与开关关闭时的历史口径可直接对照）
log_stats() {
  local since=$1 ip out
  for ip in $NODES; do
    out=$(ssh $SSH_OPTS root@"$ip" "journalctl -u $SVC --since '$since' --no-pager 2>/dev/null | awk '/fast-skipped/{a++} /failover route broadcast degraded/{b++} /PARTIAL_READ/{c++} /not held by candidate/{d++; if (match(\$0, /suppressed [0-9]+ similar skips/)) { s=substr(\$0, RSTART+11, RLENGTH-11); sub(/ similar skips/, \"\", s); e+=s }} /owner probe failed/{f++} /addr-mismatch/{g++} END{printf \"fast_skipped=%d degraded=%d partial_read=%d notheld=%d notheld_sup=%d notheld_real=%d probe_failed=%d addrmismatch=%d\", a+0,b+0,c+0,d+0,e+0,d+e,f+0,g+0}'" 2>&1)
    echo "STAT $ip $out"
  done
}

# ---- 孤儿副本扫描（v2.6.0 B1 / F-B1c）----
# 背景：20261219 六轮 R7-5 baseline 中后四轮出现"客户端写成功、三机都读不到"，
# node-a 日志持续打出
#   orphan_replica region=9223372036854776449 rows=5→17 reason=region-push:local-extra
# 即本机多出的行没有任何消费者把它并回 owner。账本是内存态，进程重启即清空，
# 因此"跑完一轮仍非空"就等于该轮存在不可见数据。
# 输出：
#   ORPHAN <ip> entries=<n> rows=<sum>      正常（本机无孤儿登记）
#   ORPHAN <ip> entries=<n> rows=<sum> detail...
#   ORPHAN <ip> unsupported:<err>           二进制未支持 SHOW ORPHAN REPLICAS
orphan_scan() {
  local ip out sum
  for ip in $NODES; do
    out=$(sql_on "$ip" "show orphan replicas;" 2>&1)
    case "$out" in
      *unknown*|*syntax*|*not\ support*|*Unsupported*)
        echo "ORPHAN $ip unsupported:$(printf '%s' "$out" | tr '\n' ' ')"
        continue
        ;;
    esac
    sum=$(printf '%s\n' "$out" | awk -F'\t' 'NF>=3 { n++; s+=$3 } END { printf "%d %d", n+0, s+0 }')
    echo "ORPHAN $ip entries=$(echo "$sum" | awk '{print $1}') rows=$(echo "$sum" | awk '{print $2}')"
    [ -n "$out" ] && printf '%s\n' "$out" | sed 's/^/ORPHAN_DETAIL '"$ip"' /'
  done
}

# ---- 验收基线 profile 检查 ----
# 基线口径：ha_quorum_enabled=on 且 P3 四开关全开（prevote/priority/self_demote/fence_hardening）
#   PROFILE=baseline 时任一键不为 on 即返回 1（判 FAIL）
#   PROFILE=auto（默认）只告警不改判，便于在 quorum off 等历史口径下先看数据
check_profile() {
  local want=${PROFILE:-auto} ip cfg v bad=0 k
  for ip in $NODES; do
    cfg=$(sql_on "$ip" "show config;" 2>/dev/null)
    for k in ha_quorum_enabled ha_election_prevote ha_election_priority \
             ha_owner_lease_self_demote ha_fence_hardening; do
      v=$(printf '%s\n' "$cfg" | awk -v k="$k" '$1==k {print $2; exit}')
      if [ "$v" != "on" ]; then
        echo "PROFILE_MISS $ip $k=${v:-<absent>}"
        bad=$((bad + 1))
      fi
    done
  done
  if [ "$bad" -eq 0 ]; then
    echo "PROFILE_OK baseline: quorum on + P3 four flags on (all nodes)"
    return 0
  fi
  if [ "$want" = "baseline" ]; then
    echo "PROFILE_FAIL $bad key(s) not on; PROFILE=baseline requires quorum on + P3 four flags on"
    return 1
  fi
  echo "PROFILE_WARN $bad key(s) not on; running under non-baseline profile (set PROFILE=baseline to enforce)"
  return 0
}
