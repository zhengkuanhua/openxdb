#!/bin/bash
# OpenXDB 三节点网络隔离动作（幂等，可单独用于手工演练）
#   ./isolation.sh isolate [ip]   # 默认隔离 $TARGET
#   ./isolation.sh release [ip]
#   ./isolation.sh status  [ip]
# 说明：只动 iptables，不碰数据；isolate 失败不自动清规则，需显式 release（acceptance.sh 内用 trap 兜底）。
set -u
cd "$(dirname "$0")" || exit 1
. ./lib.sh

act=${1:-isolate}
ip=${2:-$TARGET}

case "$act" in
  isolate)
    echo "ISOLATE $ip ports=[$PORTS $EXTRA_PORTS] at $(now_hms)"
    left=$(drop_rules "$ip")
    echo "DROP_RULES_ON_NODE=$left"
    ;;
  release)
    echo "RELEASE $ip at $(now_hms)"
    left=$(clear_rules "$ip")
    echo "DROP_RULES_LEFT=$left"
    [ "$left" != "0" ] && echo "WARN: 仍有残留 DROP 规则，请手工 iptables -S 核对" && exit 2
    ;;
  status)
    ssh $SSH_OPTS root@"$ip" 'iptables -S | grep DROP || echo "no DROP rule"' 2>&1
    ;;
  *)
    echo "usage: $0 {isolate|release|status} [ip]"; exit 1 ;;
esac
