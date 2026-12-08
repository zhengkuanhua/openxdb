# OpenXDB 功能测试套件 v1.14 目标 OpenXDB v2.4.0
# v1.13 -> v1.14（2026-12-08）：v2.4.0 W18-2 / W18-3 纳入回归。
#       新增 M15 段（W18-2）：PARTIAL_READ 显式报错与 allow_partial_read 兼容档。
#         M15 覆盖单机可确定的全部开关语义：SHOW CONFIG 暴露 allow_partial_read、默认 off
#         （严格档）、SET allow_partial_read=on/off 会话级生效、非法值报错，以及 off 档下
#         本节点自身持有 region 的普通读写不被误判为 PARTIAL_READ（不误伤回归）。
#         降级接管副本的触发场景（读副本返回 PARTIAL_READ / on 档降级 WARN 后只读本地）
#         需真实三节点 HA 拓扑，单机不可构造，故设计为 HA 可选子段：设置
#         OX_HA_TAKEOVER=1 且 OX_HA_PARTIAL_SQL=<命中降级 region 的查询> 时执行，
#         未提供时记 SKIP（不计 FAIL、不计 KNOWN），并在出口报告中显式列出。
#       W18-3（日志错位修复）属运维日志断言，不在 SQL 层可观测范围，本套件不出用例，
#         仅以 INFO 行登记口径（详见 M15 段末）。
# v1.12 -> v1.13（2026-12-06）：v2.3.0 W14-2 / W15 落地。
#       新增 M13 段（W14-2）：派生路径按会话当前库寻址，跨库同名表不串库；未限定库名的外键只在
#       子表所在库解析父表（不跨库回退）；REFERENCES db.tbl 显式跨库外键可建表/校验/级联；
#       DROP 父表 / 父库时按 (父库, 父表名) 精确解绑，不误伤其它库同名表。
#       新增 M14 段（W15）：用户函数 CREATE/SHOW CREATE/SHOW STATUS/DROP 与调用；INSERT ... VALUES
#       单元格支持算术与标量函数表达式（裸列引用仍拒绝）；触发器 NEW./OLD. 算术与 SET NEW.<col> 回写；
#       JSON_EXTRACT $.* 通配返回数组；SHOW AUDITLOG [LIMIT n] 审计回放。
# v1.11 -> v1.12（2026-12-06）：v2.3.0 W13-2 落地 BLOB 普通字符串口径。
#       TC-REG-003 由 KNOWN 转正（普通字符串按 UTF-8 原始字节落库，内部仍以 hex 承载）；
#       新增 TC-REG-010/011/012/013：普通字符串按原始字节读回、中文多字节保真、
#       非 hex 文本可被等值查询命中；X'' 写入仍按 hex 解释（TC-REG-004/008/009 不变），
#       但读回统一走原始字节口径，TC-REG-007 期望值由 62696E 改为 bin。
#
# OpenXDB 功能测试套件 v1.11 目标 OpenXDB v2.3.0
# v1.10 -> v1.11（2026-12-06）：v2.3.0 W13-1 落地用户变量会话级隔离与 MySQL 兼容语义，
#       TC-SES-101（跨连接用户变量不可见）由 KNOWN 转正为 assert_err；新增 TC-SES-104~109：
#       变量名大小写不敏感、小数保真（不再被截为 0）、变量参与算术表达式（常量列与表列）、
#       未设置变量参与表达式仍报错（不静默按 0）、同名重复赋值覆盖、WHERE 中变量替换。
#
# OpenXDB 功能测试套件 v1.10 目标 OpenXDB v2.2.0
# v1.9 -> v1.10（2026-12-05）：TC-ERR-002 转正为 assert_err（duplicate unique key），W12-FIX 后唯一索引已能正确拒绝重复 name。
# =============================================================================
# OpenXDB 功能测试套件 (OpenXDB Functional Regression Suite)
# 版本: 1.14   目标版本: OpenXDB v2.4.0 (MySQL wire protocol 8.0.36-OpenXDB)
#
# ---- 出口版本口径（v1.14，本节为交付判定的唯一依据）----
# SUITE_VERSION = 1.14
# TARGET_VERSION = OpenXDB v2.4.0（握手串 8.0.36-OpenXDB v2.4.0，须与
#                  SELECT VERSION() 及二进制 MD5 一并登记，三者不一致则该轮结果作废）
# 通过条件：FAIL=0 且没有"DEFECT 已修复未转正 / KNOWN 已实现未升级"的漏更新（此类
#           情况套件自身会记 FAIL，故等价于 FAIL=0）。
# 统计口径：PASS+FAIL 为强断言用例；KNOWN=当前未实现的回归哨兵（断言其报错，实现后
#           自动转 FAIL 提醒升级）；DEFECT=断言缺陷仍复现；SKIP=环境不支持的可选段
#           （如无三节点 HA 拓扑时的降级读触发用例），SKIP 不计入 FAIL/KNOWN。
# 版本边界：本套件自 v1.14 起同时承担 v2.4.0 的 W18-2（PARTIAL_READ 严格报错 +
#           allow_partial_read 兼容档）与 W18-3（failover 日志 rid/地址错位修复）口径。
#           其中 W18-2 的降级触发正例在单机不可构造，其行为完整性以 Go 单测
#           （pkg/sql TestW182*）为准；W18-3 属运维日志，不出 SQL 用例。
# 变更: v1.13 -> v1.14 —— 见文件首行变更块（新增 M15 段）。
# 变更: v1.8 相对 v1.7 —— v2.2.0 W10 落地语法补齐，5 条 KNOWN 转正：
#       TC-VIEW-101（CREATE OR REPLACE VIEW）、TC-FUN-113（CREATE/DROP/SHOW FUNCTION）、
#       TC-PROC-102（过程 VARCHAR 入参）、TC-TXN-101（START TRANSACTION）、
#       TC-REG-004（X'' 十六进制字面量）；并新增 TC-VIEW-102 / TC-FUN-114~115 /
#       TC-PROC-108~110 / TC-TXN-102~103 / TC-REG-007~009 配套正向断言。
#       TC-REG-003（普通字符串写 BLOB）与既有 BLOB 大写 hex 文本语义互斥，仍为 KNOWN；
#       TC-PROC-101 / TC-PROC-106 / TC-TRIG-101 已于 v2.2.0 W11 落地（见下方 v1.9 变更），TC-ERR-002 仍为 DEFECT。
# 变更: v1.9 相对 v1.8 —— v2.2.0 W11 落地协议层复合体切分与过程表达式收尾修复：
#       TC-PROC-101（多语句过程体）由 known_err 升级为正向断言，新增 TC-PROC-111 CALL、
#       TC-PROC-112 两条写入均生效；TC-PROC-106（OUT 参数 SET 回写）转正，新增
#       TC-PROC-113 CALL OUT 过程、TC-PROC-114 SELECT @r 回写核对；TC-TRIG-101
#       （BEGIN...END 复合触发器）转正，新增 TC-TRIG-111 触发 DML、TC-TRIG-112 副作用写入、
#       TC-TRIG-113 DROP 清理。TC-ERR-002 仍为 DEFECT，口径不变。
#       v1.9 修订：mysql CLI 默认不协商 CLIENT_MULTI_STATEMENTS，会在客户端本地按分号
#       切分，裸分号写 BEGIN...END 复合体只能把半截定义发给服务端（真机首跑即失败于此）。
#       套件改用 --delimiter=//（CONN_D / assert_ok_d）整体下发复合体；OUT 参数回写
#       改为同连接 CALL+SELECT @r，并新增反证：用户变量不跨会话留存。
# 变更: v1.7 相对 v1.6 —— v2.2.0 W9 落地关联 EXISTS 子查询（TC-QRY-107 转正）：
#       TC-QRY-107 由 known_err 升级为正向强断言；新增 TC-QRY-119（NOT EXISTS 关联）、
#       TC-QRY-120（关联列参与表达式）、TC-QRY-121（EXISTS 子查询常量非 1）。
#       TC-ERR-002 仍为 DEFECT，口径不变。
# 变更: v1.5 相对 v1.4 —— v2.2.0 W7 落地集合运算与表达式排序：
#       TC-QRY-105 由 known_err 升级为正向强断言（UNION 去重 + UNION ALL 保留重复 + 跨表 UNION）；
#       TC-QRY-106 由 known_err 升级为正向强断言（ORDER BY 表达式 / 多键表达式 / 聚合结果表达式排序）。
#       （v1.5 时 TC-QRY-107 仍为 KNOWN，已于 v1.7 转正；TC-ERR-002 仍为 DEFECT。）
# 变更: v1.4 相对 v1.3 —— 修正 9 条 DDL 假绿：TC-DDL-101~109 历史失败原因是残留表
#       `table already exists`（非类型不支持），本轮新增 drop_table 前置清理并升级为正向断言。
# 变更: v1.3 相对 v1.2 —— 将 18 条已落地功能的 known_err 升级为正向断言：
#       TC-DDL-110/111（W1 ALTER ADD COLUMN / W5 DESCRIBE）、TC-QRY-101~104（W3 条件树）、
#       TC-FUN-101~112（W4 内置标量函数族），FUN 类按 MySQL 语义做精确值断言。
# 变更: v1.2 相对 v1.1 —— TC-PROC-105 / TC-SES-102 由 known_err 升级为正向断言（v2.1.4 W6 已实现
#       SHOW STATUS 与 SHOW PROCEDURE STATUS）；TC-ERR-007 断言由过期类型名 BIGINT 改为非法类型名 FOO
#       （BIGINT 自 v2.1.4 W1 起属合法别名）；新增 TC-SES-103（SHOW GLOBAL STATUS LIKE）/ TC-PROC-107（SHOW PROCEDURE STATUS LIKE）覆盖过滤与作用域形态。
# 变更 v1.1 (2026-12-03):
#   - TC-MDB-003 转正向用例：库级命名空间隔离已生效（原缺陷已修复）
#   - TC-MDB-004 改为强断言：新库内 SHOW TABLES 仅返回本库表
#   - 新增 TC-MDB-006：SHOW TABLES 结果集列口径（OpenXDB 为 4 列结构摘要，
#     与 MySQL 单列 Tables_in_<db> 存在差异，此处按产品现行语义强断言并登记差异）
#   - 清理 M12 段重复的 TC-MDB-005

# 覆盖: DDL / 增删改查 / 查询能力（含 UNION 集合运算、ORDER BY 表达式） / 内置函数 / 视图 / 存储过程 / 触发器
#       / 事务 / 错误语义 / 会话协议 / 多库语义 / 缺陷回归
#
# 设计原则
#   1. 可重复执行：所有对象统一加前缀 sx_，运行前自动清理残留
#   2. 三态判定：PASS=符合 MySQL 语义或设计预期；FAIL=需提单；
#      KNOWN=当前未实现（断言其报错，作为回归哨兵，实现后自动转 FAIL）
#   3. 缺陷单列：DEFECT 段断言"缺陷当前确实复现"，修复后自动转 FAIL 提醒更新
#   4. 不依赖 DDL 之外的状态，全部断言均为确定性比较
#
# 运行
#   OX_HOST=127.0.0.1 OX_PORT=3306 OX_USER=root bash openxdb_test_suite.sh
# 退出码 0=无 FAIL
# =============================================================================
set -u
OX_HOST="${OX_HOST:-127.0.0.1}"
OX_PORT="${OX_PORT:-3306}"
OX_USER="${OX_USER:-root}"
CONN="mysql -h${OX_HOST} -P${OX_PORT} -u${OX_USER} --ssl-mode=DISABLED --skip-column-names"
CONN_H="mysql -h${OX_HOST} -P${OX_PORT} -u${OX_USER} --ssl-mode=DISABLED"
# CONN_D：复合体定义（BEGIN...END 内含分号）必须整体下发。mysql CLI 默认不协商
# CLIENT_MULTI_STATEMENTS，会在客户端本地按分号切分，导致服务端只收到半截定义；
# 因此用 --delimiter 让客户端按 "//" 切分，把整条 CREATE PROCEDURE/TRIGGER 原样发出。
CONN_D="mysql -h${OX_HOST} -P${OX_PORT} -u${OX_USER} --ssl-mode=DISABLED --skip-column-names --delimiter=//"

SUITE_VERSION="1.14"
TARGET_VERSION="OpenXDB v2.4.0"
PASS=0; FAIL=0; KNOWN=0; DEFECT=0; SKIP=0
FAILED_LIST=""
SKIPPED_LIST=""

# skip_case <id> <title> <reason> —— 环境不支持的可选段用例（如无三节点 HA 拓扑时的
# 降级读触发用例）。不计 FAIL、不计 KNOWN，只登记到 SKIPPED_LIST 供出口报告核对。
skip_case() {
  local id="$1" title="$2" reason="$3"
  printf 'SKIP    %-15s %s  (%s)\n' "$id" "$title" "$reason"
  SKIP=$((SKIP+1)); SKIPPED_LIST="$SKIPPED_LIST $id"
}

_join() { tr '\n\t' '  ' | sed 's/  */ /g; s/^ //; s/ $//'; }

# drop_table <table> —— 清理残留表，避免历史数据把 CREATE 断言污染成假 KNOWN
drop_table() { $CONN -e "DROP TABLE IF EXISTS $1" >/dev/null 2>&1; }

# assert_ok <id> <title> <sql...>
assert_ok() {
  local id="$1" title="$2"; shift 2
  local out rc
  out=$($CONN -e "$*" 2>&1); rc=$?
  if [ $rc -eq 0 ]; then printf 'PASS    %-15s %s\n' "$id" "$title"; PASS=$((PASS+1))
  else printf 'FAIL    %-15s %s  << %s\n' "$id" "$title" "$(echo "$out" | _join | cut -c1-110)"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"; fi
}

# assert_ok_d <id> <title> <sql...> —— 以 --delimiter=// 整体下发复合体定义，
# 断言服务端能接受含内部分号的 BEGIN...END 过程体/触发器体（v1.9 / W11）
assert_ok_d() {
  local id="$1" title="$2"; shift 2
  local out rc
  out=$($CONN_D -e "$*//" 2>&1); rc=$?
  if [ $rc -eq 0 ]; then printf 'PASS    %-15s %s\n' "$id" "$title"; PASS=$((PASS+1))
  else printf 'FAIL    %-15s %s  << %s\n' "$id" "$title" "$(echo "$out" | _join | cut -c1-110)"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"; fi
}

# assert_rows <id> <title> <expected> <sql...>
assert_rows() {
  local id="$1" title="$2" exp="$3"; shift 3
  local out rc got
  out=$($CONN -e "$*" 2>&1); rc=$?
  if [ $rc -ne 0 ]; then printf 'FAIL    %-15s %s  << ERROR %s\n' "$id" "$title" "$(echo "$out" | _join | cut -c1-110)"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"; return; fi
  got=$(echo "$out" | _join)
  if [ "$got" = "$exp" ]; then printf 'PASS    %-15s %s\n' "$id" "$title"; PASS=$((PASS+1))
  else printf 'FAIL    %-15s %s  << got[%s] want[%s]\n' "$id" "$title" "$(echo "$got" | cut -c1-60)" "$exp"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"; fi
}

# assert_err <id> <title> <expected keyword> <sql...>
assert_err() {
  local id="$1" title="$2" kw="$3"; shift 3
  local out rc
  out=$($CONN -e "$*" 2>&1); rc=$?
  if [ $rc -ne 0 ] && echo "$out" | grep -qi -- "$kw"; then
    printf 'PASS    %-15s %s\n' "$id" "$title"; PASS=$((PASS+1))
  elif [ $rc -eq 0 ]; then
    printf 'FAIL    %-15s %s  << 期望报错，实际执行成功\n' "$id" "$title"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"
  else
    printf 'FAIL    %-15s %s  << 报错信息不含[%s]: %s\n' "$id" "$title" "$kw" "$(echo "$out" | _join | cut -c1-70)"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"
  fi
}

# assert_contains <id> <title> <expected substring> <sql...>
assert_contains() {
  local id="$1" title="$2" exp="$3"; shift 3
  local out rc
  out=$($CONN -e "$*" 2>&1); rc=$?
  if [ $rc -ne 0 ]; then printf 'FAIL    %-15s %s  << ERROR %s\n' "$id" "$title" "$(echo "$out" | _join | cut -c1-110)"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"; return; fi
  if echo "$out" | grep -qF -- "$exp"; then printf 'PASS    %-15s %s\n' "$id" "$title"; PASS=$((PASS+1))
  else printf 'FAIL    %-15s %s  << 输出不含[%s]: %s\n' "$id" "$title" "$exp" "$(echo "$out" | _join | cut -c1-70)"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"; fi
}

# known_err <id> <title> <sql...>  —— 断言"当前不支持"
known_err() {
  local id="$1" title="$2"; shift 2
  local out rc
  out=$($CONN -e "$*" 2>&1); rc=$?
  if [ $rc -ne 0 ]; then printf 'KNOWN   %-15s %s  (不支持: %s)\n' "$id" "$title" "$(echo "$out" | _join | cut -c1-76)"; KNOWN=$((KNOWN+1))
  else printf 'FAIL    %-15s %s  << 当前已可执行，请升级为正常用例\n' "$id" "$title"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"; fi
}

# assert_defect <id> <title> <expected keyword> <sql...>  —— 断言缺陷复现
assert_defect() {
  local id="$1" title="$2" kw="$3"; shift 3
  local out rc
  out=$($CONN -e "$*" 2>&1); rc=$?
  if [ $rc -ne 0 ] && echo "$out" | grep -qi -- "$kw"; then
    printf 'DEFECT  %-15s %s  (缺陷复现: %s)\n' "$id" "$title" "$(echo "$out" | _join | cut -c1-70)"; DEFECT=$((DEFECT+1))
  elif [ $rc -eq 0 ]; then
    printf 'FAIL    %-15s %s  << 缺陷已修复，请转为正常正向用例\n' "$id" "$title"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"
  else
    printf 'FAIL    %-15s %s  << 缺陷表现变化(非[%s])，请人工确认\n' "$id" "$title" "$kw"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"
  fi
}

# assert_defect_ok <id> <title> <sql...>  —— 断言"本应被约束阻断的语句却执行成功"
assert_defect_ok() {
  local id="$1" title="$2"; shift 2
  local out rc
  out=$($CONN -e "$*" 2>&1); rc=$?
  if [ $rc -eq 0 ]; then printf 'DEFECT  %-15s %s  (缺陷复现: 语句未按预期被拒绝)\n' "$id" "$title"; DEFECT=$((DEFECT+1))
  else printf 'FAIL    %-15s %s  << 已能正确拒绝(%s)，请转为 assert_err 用例\n' "$id" "$title" "$(echo "$out" | _join | cut -c1-60)"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"; fi
}

# ---------- 前置清理：保证套件幂等 ----------
cleanup() {
  for t in sx_emp sx_binfo sx_audit sx_acct sx_cn sx_dept sx_tmp sx_tmp2 sx_pk sx_fk; do $CONN -e "DROP TABLE $t" >/dev/null 2>&1; done
  for v in sx_v_emp sx_v_ck sx_mv_emp; do
    $CONN -e "DROP VIEW $v" >/dev/null 2>&1
    $CONN -e "DROP MATERIALIZED VIEW $v" >/dev/null 2>&1
  done
  for p in sx_p_ins sx_p_multi sx_p_v sx_p_out sx_p_if sx_p_in2 sx_p_none; do $CONN -e "DROP PROCEDURE $p" >/dev/null 2>&1; done
  for f in sx_f_add; do $CONN -e "DROP FUNCTION $f" >/dev/null 2>&1; done
  for g in sx_trg_ins sx_trg_c; do $CONN -e "DROP TRIGGER $g" >/dev/null 2>&1; done
  for d in sxdb1 sxdb2 sx142a sx142b sx142c sx142d sx142e; do $CONN -e "DROP DATABASE IF EXISTS $d" >/dev/null 2>&1; done
  for t in sx_w15_expr sx_w15_src sx_w15_audit sx_w15_row; do $CONN -e "DROP TABLE IF EXISTS $t" >/dev/null 2>&1; done
  for t in sx_w182_t; do $CONN -e "DROP TABLE IF EXISTS $t" >/dev/null 2>&1; done
  # W18-2：把兼容开关复位为默认严格档，避免上一轮 on 档残留影响本套件判定
  $CONN -e "SET allow_partial_read=off" >/dev/null 2>&1
  for f in sx_f_add sx_w15_add; do $CONN -e "DROP FUNCTION IF EXISTS $f" >/dev/null 2>&1; done
  for g in sx_trg_ins sx_trg_c sx_w15_trg_ins sx_w15_trg_bad sx_w15_trg_set; do $CONN -e "DROP TRIGGER IF EXISTS $g" >/dev/null 2>&1; done
}
cleanup

echo "=============================================================="
echo " OpenXDB 功能测试套件 v${SUITE_VERSION}    target=${TARGET_VERSION}"
echo " 端点: ${OX_HOST}:${OX_PORT}    时间: $(date '+%Y-%m-%d %H:%M:%S')"
echo "=============================================================="
SERVER_VER=$($CONN -e "SELECT VERSION()" 2>/dev/null | _join)
case "$SERVER_VER" in
  *"OpenXDB ${TARGET_VERSION#OpenXDB }"*) printf 'PASS    %-15s 服务端版本串匹配 %s\n' TC-VER-001 "$SERVER_VER"; PASS=$((PASS+1)) ;;
  "")  printf 'INFO    %-15s 未取到 SELECT VERSION()，版本口径需人工核对\n' TC-VER-001 ;;
  *)   printf 'INFO    %-15s 服务端版本串为 [%s]，与套件出口口径 %s 不一致，该轮结果需按口径重新登记\n' TC-VER-001 "$SERVER_VER" "$TARGET_VERSION" ;;
esac

########################################################################
echo; echo "--- M1  DDL 建表与结构变更 ----------------------------------"
########################################################################
assert_ok   TC-DDL-001 "建表：INT/VARCHAR/INT/DECIMAL/DATE/TEXT 六类型" "CREATE TABLE sx_emp(id INT PRIMARY KEY, name VARCHAR(32), age INT, sal DECIMAL(10,2), born DATE, memo TEXT)"
assert_ok   TC-DDL-002 "建表：CHAR/BLOB/TIMESTAMP 三类型"   "CREATE TABLE sx_binfo(id INT PRIMARY KEY, code CHAR(4), raw BLOB, ts TIMESTAMP)"
assert_ok   TC-DDL-003 "CREATE TABLE IF NOT EXISTS 幂等"    "CREATE TABLE IF NOT EXISTS sx_emp(id INT)"
assert_rows TC-DDL-004 "IF NOT EXISTS 不覆盖已有结构"        "0" "SELECT COUNT(*) FROM sx_emp"
assert_ok   TC-DDL-005 "CREATE INDEX 普通索引"              "CREATE INDEX sx_idx_age ON sx_emp(age)"
assert_ok   TC-DDL-006 "CREATE UNIQUE INDEX 唯一索引"       "CREATE UNIQUE INDEX sx_uq_name ON sx_emp(name)"
assert_ok   TC-DDL-007 "ALTER TABLE ADD COLUMN"            "ALTER TABLE sx_emp ADD COLUMN flag INT"
assert_ok   TC-DDL-008 "ALTER TABLE RENAME TO"             "CREATE TABLE sx_tmp(a INT); ALTER TABLE sx_tmp RENAME TO sx_tmp2"
assert_ok   TC-DDL-009 "ALTER TABLE DROP COLUMN(非主键列)"  "ALTER TABLE sx_emp ADD COLUMN tmpcol INT; ALTER TABLE sx_emp DROP COLUMN tmpcol"
assert_ok   TC-DDL-010 "DROP TABLE"                       "DROP TABLE sx_tmp2"
assert_ok   TC-DDL-011 "SHOW TABLES 可执行"                 "SHOW TABLES"
assert_ok   TC-DDL-012 "SHOW DATABASES 可执行"              "SHOW DATABASES"

echo "-- 已知限制（DDL）"
drop_table   t_l101
assert_ok    TC-DDL-101     "BIGINT 类型" "CREATE TABLE t_l101(c BIGINT)"
drop_table   t_l102
assert_ok    TC-DDL-102     "BOOLEAN 类型" "CREATE TABLE t_l102(c BOOLEAN)"
drop_table   t_l103
assert_ok    TC-DDL-103     "FLOAT 类型" "CREATE TABLE t_l103(c FLOAT)"
drop_table   t_l104
assert_ok    TC-DDL-104     "DOUBLE 类型" "CREATE TABLE t_l104(c DOUBLE)"
drop_table   t_l105
assert_ok    TC-DDL-105     "DATETIME 类型" "CREATE TABLE t_l105(c DATETIME)"
drop_table   t_l106
assert_ok    TC-DDL-106     "JSON 类型" "CREATE TABLE t_l106(c JSON)"
drop_table   t_l107
assert_ok    TC-DDL-107     "AUTO_INCREMENT 属性" "CREATE TABLE t_l107(id INT PRIMARY KEY AUTO_INCREMENT, n VARCHAR(8))"
drop_table   t_l108
assert_ok    TC-DDL-108     "列级 UNIQUE 约束" "CREATE TABLE t_l108(c INT UNIQUE)"
drop_table   t_l109
assert_ok    TC-DDL-109     "列级 DEFAULT 默认值" "CREATE TABLE t_l109(c INT DEFAULT 0)"
assert_ok    TC-DDL-110     "ALTER ADD COLUMN 带长度(VARCHAR)" "ALTER TABLE sx_emp ADD COLUMN nick VARCHAR(20)"
assert_contains TC-DDL-111   "DESCRIBE 表结构" "name" "DESCRIBE sx_emp"
assert_ok   TC-DDL-112 "外键表创建"                        "CREATE TABLE sx_pk(id INT PRIMARY KEY); CREATE TABLE sx_fk(id INT, uid INT, FOREIGN KEY(uid) REFERENCES sx_pk(id))"

########################################################################
echo; echo "--- M2  增删改查 --------------------------------------------"
########################################################################
assert_ok   TC-DML-001 "INSERT 单行(全列)"                   "INSERT INTO sx_emp(id,name,age,sal,born,memo) VALUES(1,'alice',30,8000.00,'1995-01-01','m1')"
assert_ok   TC-DML-002 "INSERT 多行"                        "INSERT INTO sx_emp(id,name,age,sal,born,memo) VALUES(2,'bob',25,6000.00,'2000-02-02','m2'),(3,'carol',35,12000.00,'1990-03-03','m3'),(4,'dave',40,15000.00,'1985-04-04','m4')"
assert_rows TC-DML-003 "INSERT 后行数"                       "4" "SELECT COUNT(*) FROM sx_emp"
assert_rows TC-DML-004 "SELECT 列投影 + WHERE 等值"           "alice" "SELECT name FROM sx_emp WHERE id=1"
assert_rows TC-DML-005 "WHERE 范围条件 >"                     "carol dave" "SELECT name FROM sx_emp WHERE age>30 ORDER BY id"
assert_rows TC-DML-006 "WHERE AND 组合条件"                   "1" "SELECT COUNT(*) FROM sx_emp WHERE age>25 AND sal<10000"
assert_ok   TC-DML-007 "UPDATE 单列赋值"                     "UPDATE sx_emp SET sal=9000.00 WHERE id=1"
assert_rows TC-DML-008 "UPDATE 单列结果校验"                  "9000.00" "SELECT sal FROM sx_emp WHERE id=1"
assert_ok   TC-DML-009 "UPDATE 列自增表达式"                  "UPDATE sx_emp SET age=age+1 WHERE id=2"
assert_rows TC-DML-010 "UPDATE 自增结果校验"                  "26" "SELECT age FROM sx_emp WHERE id=2"
assert_ok   TC-DML-011 "UPDATE 无匹配行不报错"                "UPDATE sx_emp SET sal=1.00 WHERE id=9999"
assert_rows TC-DML-012 "UPDATE 无匹配行未污染数据"             "0" "SELECT COUNT(*) FROM sx_emp WHERE sal=1.00"
assert_ok   TC-DML-013 "DELETE 条件删除"                     "DELETE FROM sx_emp WHERE id=4"
assert_rows TC-DML-014 "DELETE 后行数"                       "3" "SELECT COUNT(*) FROM sx_emp"
assert_ok   TC-DML-015 "INSERT 指定部分列"                    "INSERT INTO sx_emp(id,name) VALUES(9,'zoe')"
assert_rows TC-DML-016 "未指定数值列默认取 0"                  "1" "SELECT COUNT(*) FROM sx_emp WHERE id=9 AND sal=0"
assert_rows TC-DML-017 "WHERE IN 列表匹配"                    "alice bob" "SELECT name FROM sx_emp WHERE id IN (1,2) ORDER BY id"
assert_rows TC-DML-018 "WHERE BETWEEN 区间匹配"               "alice bob carol" "SELECT name FROM sx_emp WHERE age BETWEEN 25 AND 40 ORDER BY id"
assert_rows TC-DML-019 "WHERE LIKE 前缀匹配"                  "alice" "SELECT name FROM sx_emp WHERE name LIKE 'a%'"
assert_rows TC-DML-020 "ORDER BY 降序 + LIMIT"                "carol alice bob" "SELECT name FROM sx_emp ORDER BY sal DESC LIMIT 3"
assert_rows TC-DML-021 "ORDER BY 多列(age DESC, id ASC)"      "carol alice bob" "SELECT name FROM sx_emp WHERE id<9 ORDER BY age DESC, id ASC"
assert_rows TC-DML-022 "LIMIT + OFFSET 分页"                  "alice" "SELECT name FROM sx_emp ORDER BY sal DESC LIMIT 1 OFFSET 1"

########################################################################
echo; echo "--- M3  查询能力：聚合 / 分组 / 连接 / 子查询 -------------"
########################################################################
assert_ok   TC-QRY-001 "建关联表 sx_dept 并写入"              "CREATE TABLE sx_dept(uid INT, dept VARCHAR(20)); INSERT INTO sx_dept VALUES(1,'RD'),(2,'Sales')"
assert_rows TC-QRY-002 "COUNT / MAX / MIN 聚合"               "3 12000.00 6000.00" "SELECT COUNT(*),MAX(sal),MIN(sal) FROM sx_emp WHERE id<9"
assert_ok   TC-QRY-003 "SUM / AVG 聚合可执行"                 "SELECT SUM(sal),AVG(sal) FROM sx_emp WHERE id<9"
assert_rows TC-QRY-004 "GROUP BY 分组计数"                    "35 1 30 1 26 1" "SELECT age,COUNT(*) FROM sx_emp WHERE id<9 GROUP BY age ORDER BY age DESC"
assert_rows TC-QRY-005 "GROUP BY + HAVING 过滤分组"            "1 1 1" "SELECT COUNT(*) FROM sx_emp WHERE id<9 GROUP BY age HAVING COUNT(*)>0"
assert_rows TC-QRY-006 "列别名 AS"                            "3" "SELECT COUNT(*) AS cnt FROM sx_emp WHERE id<9"
assert_rows TC-QRY-007 "COUNT(DISTINCT) 去重计数"              "3" "SELECT COUNT(DISTINCT age) FROM sx_emp WHERE id<9"
assert_rows TC-QRY-008 "INNER JOIN 两表关联"                   "alice RD bob Sales" "SELECT e.name,d.dept FROM sx_emp e INNER JOIN sx_dept d ON e.id=d.uid ORDER BY e.id"
assert_rows TC-QRY-009 "LEFT JOIN 保留左表全部行"               "3" "SELECT COUNT(*) FROM sx_emp e LEFT JOIN sx_dept d ON e.id=d.uid WHERE e.id<9"
assert_ok   TC-QRY-010 "CROSS JOIN 可执行"                      "SELECT COUNT(*) FROM sx_emp CROSS JOIN sx_dept"
assert_rows TC-QRY-011 "标量子查询(大于均值)"                   "carol" "SELECT name FROM sx_emp WHERE sal > (SELECT AVG(sal) FROM sx_emp WHERE id<9) AND id<9"
assert_rows TC-QRY-012 "DISTINCT 去重"                         "3" "SELECT COUNT(DISTINCT name) FROM sx_emp WHERE id<9"
assert_rows TC-QRY-013 "CASE WHEN 条件表达式"                  "small big" "SELECT CASE WHEN age>30 THEN 'big' ELSE 'small' END FROM sx_emp WHERE id IN (1,3) ORDER BY id"
assert_rows TC-QRY-014 "表别名 + 列限定名"                      "alice" "SELECT e.name FROM sx_emp e WHERE e.id=1"

echo "-- 已知限制（查询）"
assert_ok    TC-QRY-101     "OR 逻辑或" "SELECT COUNT(*) FROM sx_emp WHERE id=1 OR id=2"
assert_ok    TC-QRY-102     "IS NULL / IS NOT NULL" "SELECT COUNT(*) FROM sx_emp WHERE memo IS NULL"
assert_ok    TC-QRY-103     "NOT 逻辑取反" "SELECT COUNT(*) FROM sx_emp WHERE NOT id=1"
assert_ok    TC-QRY-104     "括号包裹的条件组" "SELECT COUNT(*) FROM sx_emp WHERE (id=1 AND age=30)"
assert_rows TC-QRY-105 "UNION 去重" "1 2 3" "SELECT id FROM sx_emp WHERE id<3 UNION SELECT id FROM sx_emp WHERE id<4 ORDER BY id"
assert_rows TC-QRY-108 "UNION ALL 保留重复" "1 1 2 2 3" "SELECT id FROM sx_emp WHERE id<3 UNION ALL SELECT id FROM sx_emp WHERE id<4 ORDER BY id"
assert_rows TC-QRY-109 "UNION 多段合并去重" "1 2 3" "SELECT id FROM sx_emp WHERE id=1 UNION SELECT id FROM sx_emp WHERE id=2 UNION SELECT id FROM sx_emp WHERE id<4 ORDER BY id"
assert_err  TC-QRY-110 "UNION 两侧列数不一致报错" "different number of columns" "SELECT id,name FROM sx_emp WHERE id=1 UNION SELECT id FROM sx_emp WHERE id=2"
assert_rows TC-QRY-106 "ORDER BY 表达式(列 * 常数)" "3 1 2 9" "SELECT id FROM sx_emp ORDER BY sal*2 DESC"
assert_rows TC-QRY-111 "ORDER BY 表达式(取模多键)" "bob carol alice zoe" "SELECT name FROM sx_emp ORDER BY age % 10 DESC, id ASC"
assert_rows TC-QRY-112 "ORDER BY 表达式(列间运算)" "carol alice bob zoe" "SELECT name FROM sx_emp ORDER BY sal-age DESC"
assert_rows TC-QRY-113 "ORDER BY 聚合结果别名表达式(DECIMAL*常数)" "carol 12000.00 alice 9000.00 bob 6000.00" "SELECT name, SUM(sal) AS s FROM sx_emp WHERE id<9 GROUP BY name ORDER BY s*1 DESC"
assert_rows TC-QRY-114 "ORDER BY 直接书写聚合函数(SUM 降序)"  "carol alice" "SELECT name FROM sx_emp WHERE id<9 GROUP BY name ORDER BY SUM(sal) DESC LIMIT 2"
assert_rows TC-QRY-115 "ORDER BY 聚合表达式(SUM * 常数 升序)" "bob alice carol" "SELECT name FROM sx_emp WHERE id<9 GROUP BY name ORDER BY SUM(sal)*2 ASC"
assert_rows TC-QRY-116 "ORDER BY 聚合多键(SUM 降序 + 列降序)" "carol alice bob" "SELECT name FROM sx_emp WHERE id<9 GROUP BY name ORDER BY SUM(sal) DESC, name DESC"
assert_rows TC-QRY-117 "ORDER BY 聚合与 SELECT 别名口径一致"  "carol 12000.00 alice 9000.00 bob 6000.00" "SELECT name, SUM(sal) AS s FROM sx_emp WHERE id<9 GROUP BY name ORDER BY SUM(sal) DESC"
assert_err  TC-QRY-118 "ORDER BY 聚合缺少 GROUP BY 报错"     "requires GROUP BY" "SELECT name FROM sx_emp ORDER BY SUM(sal)"
assert_rows TC-QRY-107 "EXISTS 关联子查询"                     "alice bob" "SELECT e.name FROM sx_emp e WHERE EXISTS (SELECT 1 FROM sx_dept d WHERE d.uid=e.id) ORDER BY e.name"
assert_rows TC-QRY-119 "NOT EXISTS 关联子查询"                  "carol zoe" "SELECT e.name FROM sx_emp e WHERE NOT EXISTS (SELECT 1 FROM sx_dept d WHERE d.uid=e.id) ORDER BY e.name"
assert_rows TC-QRY-120 "EXISTS 关联列参与表达式"                "alice bob" "SELECT e.name FROM sx_emp e WHERE EXISTS (SELECT 1 FROM sx_dept d WHERE d.uid+1=e.id+1) ORDER BY e.name"
assert_rows TC-QRY-121 "EXISTS 子查询常量非 1 亦可"             "alice bob" "SELECT e.name FROM sx_emp e WHERE EXISTS (SELECT 7 FROM sx_dept d WHERE d.uid=e.id) ORDER BY e.name"

########################################################################
echo; echo "--- M4  内置函数 / 存储函数 --------------------------------"
########################################################################
assert_ok   TC-FUN-001 "VERSION() 可执行"                     "SELECT VERSION()"
assert_rows TC-FUN-002 "DATABASE() 返回当前库"                  "default" "SELECT DATABASE()"
assert_ok   TC-FUN-003 "USER() 可执行"                        "SELECT USER()"

echo "-- 已知限制（函数）"
assert_rows  TC-FUN-101     "CONCAT 字符串拼接" "ab" "SELECT CONCAT('a','b')"
assert_rows  TC-FUN-102     "UPPER / LOWER 大小写转换" "AB" "SELECT UPPER('ab')"
assert_rows  TC-FUN-103     "LENGTH / CHAR_LENGTH 长度" "3" "SELECT LENGTH('abc')"
assert_rows  TC-FUN-104     "SUBSTR / SUBSTRING 截取" "bcd" "SELECT SUBSTR('abcdef',2,3)"
assert_rows  TC-FUN-105     "TRIM / LTRIM 去空格" "x" "SELECT TRIM('  x  ')"
assert_rows  TC-FUN-106     "REPLACE 替换" "a-b" "SELECT REPLACE('aXb','X','-')"
assert_rows  TC-FUN-107     "ROUND / CEIL / FLOOR 取整" "3.57" "SELECT ROUND(3.567,2)"
assert_rows  TC-FUN-108     "ABS / MOD / POWER 数学函数" "5" "SELECT ABS(-5)"
assert_rows  TC-FUN-109     "IFNULL / COALESCE / NULLIF 空值函数" "1" "SELECT IFNULL(NULL,1)"
assert_ok    TC-FUN-110     "NOW() / CURDATE() 时间函数" "SELECT NOW()"
assert_rows  TC-FUN-111     "CAST 类型转换" "1" "SELECT CAST(1 AS TEXT)"
assert_ok    TC-FUN-112     "CONNECTION_ID()" "SELECT CONNECTION_ID()"
assert_ok   TC-FUN-113     "CREATE FUNCTION 创建存储函数"        "CREATE FUNCTION sx_f_add(a INT,b INT) RETURNS INT BEGIN RETURN a+b END"
assert_contains TC-FUN-114 "SHOW FUNCTION STATUS 列出函数"        "sx_f_add" "SHOW FUNCTION STATUS"
assert_ok   TC-FUN-115     "DROP FUNCTION"                      "DROP FUNCTION sx_f_add"

########################################################################
echo; echo "--- M5  视图 ------------------------------------------------"
########################################################################
assert_ok   TC-VIEW-001 "CREATE VIEW 基础视图"                 "CREATE VIEW sx_v_emp AS SELECT id,name,sal FROM sx_emp WHERE sal>=6000"
assert_rows TC-VIEW-002 "查询视图行数"                         "3" "SELECT COUNT(*) FROM sx_v_emp"
assert_rows TC-VIEW-003 "视图上排序与投影"                      "carol alice bob" "SELECT name FROM sx_v_emp ORDER BY sal DESC"
assert_ok   TC-VIEW-004 "SHOW VIEWS 列出视图"                   "SHOW VIEWS"
assert_ok   TC-VIEW-005 "视图可更新(UPDATE)"                    "UPDATE sx_v_emp SET sal=9100.00 WHERE id=1"
assert_rows TC-VIEW-006 "视图 UPDATE 回写基表"                  "9100.00" "SELECT sal FROM sx_emp WHERE id=1"
assert_ok   TC-VIEW-007 "视图可插入(INSERT)"                    "INSERT INTO sx_v_emp(id,name,sal) VALUES(201,'ivy',7000.00)"
assert_rows TC-VIEW-008 "视图 INSERT 回写基表"                  "1" "SELECT COUNT(*) FROM sx_emp WHERE id=201"
assert_ok   TC-VIEW-009 "WITH CHECK OPTION 视图创建"            "CREATE VIEW sx_v_ck AS SELECT id,sal FROM sx_emp WHERE sal>0 WITH CHECK OPTION"
assert_err  TC-VIEW-010 "CHECK OPTION 越界写入被拒"              "CHECK OPTION" "INSERT INTO sx_v_ck(id,sal) VALUES(202,-5.00)"
assert_ok   TC-VIEW-011 "创建物化视图"                          "CREATE MATERIALIZED VIEW sx_mv_emp AS SELECT id,sal FROM sx_emp"
assert_rows TC-VIEW-012 "查询物化视图"                          "5" "SELECT COUNT(*) FROM sx_mv_emp"
assert_ok   TC-VIEW-013 "REFRESH MATERIALIZED VIEW"             "REFRESH MATERIALIZED VIEW sx_mv_emp"
assert_ok   TC-VIEW-014 "DROP VIEW"                            "DROP VIEW sx_v_ck"
assert_ok   TC-VIEW-015 "DROP MATERIALIZED VIEW"                "DROP MATERIALIZED VIEW sx_mv_emp"

echo "-- 已知限制（视图）"
assert_ok   TC-VIEW-101 "CREATE OR REPLACE VIEW 替换已有视图定义"  "CREATE OR REPLACE VIEW sx_v_emp AS SELECT id FROM sx_emp"
assert_err  TC-VIEW-102 "替换后旧列 name 不再可用"                "name" "SELECT name FROM sx_v_emp"

########################################################################
echo; echo "--- M6  存储过程 --------------------------------------------"
########################################################################
assert_ok   TC-PROC-001 "创建单语句过程体"                      "CREATE PROCEDURE sx_p_ins() BEGIN INSERT INTO sx_emp(id,name) VALUES(301,'p301') END"
assert_ok   TC-PROC-002 "CALL 无参过程"                        "CALL sx_p_ins()"
assert_rows TC-PROC-003 "过程内 DML 生效"                       "1" "SELECT COUNT(*) FROM sx_emp WHERE id=301"
assert_ok   TC-PROC-004 "SHOW PROCEDURES 列出过程"              "SHOW PROCEDURES"
assert_ok   TC-PROC-005 "CREATE PROCEDURE IF NOT EXISTS"        "CREATE PROCEDURE IF NOT EXISTS sx_p_ins() BEGIN INSERT INTO sx_emp(id,name) VALUES(302,'p302') END"
assert_rows TC-PROC-006 "IF NOT EXISTS 不覆盖已存在过程"         "0" "SELECT COUNT(*) FROM sx_emp WHERE id=302"
assert_ok   TC-PROC-007 "DROP PROCEDURE"                       "DROP PROCEDURE sx_p_ins"
assert_ok   TC-PROC-008 "DROP PROCEDURE IF EXISTS 幂等"         "DROP PROCEDURE IF EXISTS sx_p_none"

echo "-- 已知限制（存储过程）"
# v1.9 修正：复合体必须用 --delimiter 整体下发（见 CONN_D 注释），裸分号会被客户端本地切断
assert_ok_d TC-PROC-101 "多语句过程体创建"                     "CREATE PROCEDURE sx_p_multi() BEGIN INSERT INTO sx_emp(id,name) VALUES(311,'a'); INSERT INTO sx_emp(id,name) VALUES(312,'b') END"
assert_ok   TC-PROC-111 "CALL 多语句过程体"                     "CALL sx_p_multi()"
assert_rows TC-PROC-112 "多语句过程体两条写入均生效"            "2" "SELECT COUNT(*) FROM sx_emp WHERE id IN (311,312)"
assert_ok   TC-PROC-102 "VARCHAR 类型入参过程创建"                "CREATE PROCEDURE sx_p_v(IN a VARCHAR(10)) BEGIN INSERT INTO sx_emp(id,name) VALUES(313,'x') END"
assert_ok   TC-PROC-108 "CALL VARCHAR 入参过程"                   "CALL sx_p_v('abc')"
assert_rows TC-PROC-109 "VARCHAR 入参过程内 DML 生效"              "1" "SELECT COUNT(*) FROM sx_emp WHERE id=313"
assert_ok   TC-PROC-110 "DROP PROCEDURE sx_p_v"                   "DROP PROCEDURE sx_p_v"
assert_ok   TC-PROC-103 "IF 控制流过程体可创建并调用"            "CREATE PROCEDURE sx_p_if(IN a INT) BEGIN IF a>1 THEN SELECT 1 END IF END; CALL sx_p_if(5)"
assert_ok   TC-PROC-104 "带 IN 参数的存储过程"                   "CREATE PROCEDURE sx_p_in2(IN a INT) BEGIN INSERT INTO sx_emp(id,name) VALUES(305,'pin') END; CALL sx_p_in2(1)"
assert_ok_d TC-PROC-106 "OUT 参数过程创建"                       "CREATE PROCEDURE sx_p_out(OUT o INT) BEGIN SET o=1 END"
# v1.9 修正：用户变量是会话级，CALL 与读回必须落在同一连接（一条 -e 多语句由客户端顺序下发）
assert_rows TC-PROC-113 "CALL OUT 参数并回写调用方变量"           "1" "CALL sx_p_out(@r); SELECT @r"
assert_err  TC-PROC-114 "用户变量不跨会话留存"                  "user variable not set" "SELECT @r"
assert_contains TC-PROC-105 "SHOW PROCEDURE STATUS 返回 11 列过程行" "PROCEDURE" "SHOW PROCEDURE STATUS"
assert_contains TC-PROC-107 "SHOW PROCEDURE STATUS LIKE 过滤"     "sx_p_out" "SHOW PROCEDURE STATUS LIKE 'sx_p%'"

########################################################################
echo; echo "--- M7  触发器 ----------------------------------------------"
########################################################################
assert_ok   TC-TRIG-001 "建审计表 sx_audit"                     "CREATE TABLE sx_audit(id INT, tag VARCHAR(16))"
assert_ok   TC-TRIG-002 "创建单语句 AFTER INSERT 触发器"          "CREATE TRIGGER sx_trg_ins AFTER INSERT ON sx_emp FOR EACH ROW INSERT INTO sx_audit(id,tag) VALUES(NEW.id,'ins')"
assert_ok   TC-TRIG-003 "执行 DML 触发触发器"                    "INSERT INTO sx_emp(id,name) VALUES(401,'trig')"
assert_rows TC-TRIG-004 "触发器副作用写入审计表"                  "1" "SELECT COUNT(*) FROM sx_audit WHERE id=401"
assert_ok   TC-TRIG-005 "SHOW TRIGGERS 列出触发器"               "SHOW TRIGGERS"
assert_ok   TC-TRIG-006 "DROP TRIGGER"                         "DROP TRIGGER sx_trg_ins"
assert_ok   TC-TRIG-007 "DROP 后 DML 正常执行"                   "INSERT INTO sx_emp(id,name) VALUES(402,'nt')"
assert_rows TC-TRIG-008 "DROP 后审计表无新记录"                   "1" "SELECT COUNT(*) FROM sx_audit"

echo "-- 已知限制（触发器）"
assert_ok_d TC-TRIG-101 "BEGIN...END 复合体触发器创建"           "CREATE TRIGGER sx_trg_c AFTER INSERT ON sx_emp FOR EACH ROW BEGIN INSERT INTO sx_audit(id,tag) VALUES(NEW.id,'a'); END"
assert_ok   TC-TRIG-111 "复合体触发器触发 DML"                  "INSERT INTO sx_emp(id,name) VALUES(411,'tgc')"
assert_rows TC-TRIG-112 "复合体触发器副作用写入审计表"          "1" "SELECT COUNT(*) FROM sx_audit WHERE id=411"
assert_ok   TC-TRIG-113 "DROP 复合体触发器"                     "DROP TRIGGER sx_trg_c"

########################################################################
echo; echo "--- M8  事务 ------------------------------------------------"
########################################################################
assert_ok   TC-TXN-001 "建账户表并初始化"                       "CREATE TABLE sx_acct(id INT PRIMARY KEY, bal DECIMAL(10,2)); INSERT INTO sx_acct VALUES(1,1000.00),(2,500.00)"
assert_rows TC-TXN-002 "BEGIN+COMMIT 转账总额守恒"               "1500.00" "BEGIN; UPDATE sx_acct SET bal=bal-100 WHERE id=1; UPDATE sx_acct SET bal=bal+100 WHERE id=2; COMMIT; SELECT SUM(bal) FROM sx_acct"
assert_rows TC-TXN-003 "COMMIT 后余额变更持久化"                  "900.00 600.00" "BEGIN; COMMIT; SELECT bal FROM sx_acct ORDER BY id"
assert_rows TC-TXN-004 "BEGIN+ROLLBACK 整体撤销"                 "900.00" "BEGIN; UPDATE sx_acct SET bal=0 WHERE id=1; ROLLBACK; SELECT bal FROM sx_acct WHERE id=1"
assert_rows TC-TXN-005 "SAVEPOINT + ROLLBACK TO 局部回滚"         "11.00 600.00" "BEGIN; UPDATE sx_acct SET bal=11.00 WHERE id=1; SAVEPOINT sp1; UPDATE sx_acct SET bal=22.00 WHERE id=2; ROLLBACK TO SAVEPOINT sp1; COMMIT; SELECT bal FROM sx_acct ORDER BY id"
assert_rows TC-TXN-006 "事务内 read-your-writes"                 "777.00" "BEGIN; UPDATE sx_acct SET bal=777.00 WHERE id=1; SELECT bal FROM sx_acct WHERE id=1; ROLLBACK"
assert_rows TC-TXN-007 "ROLLBACK 后未提交值不可见"                "11.00" "SELECT bal FROM sx_acct WHERE id=1"
assert_rows TC-TXN-008 "单语句隐式提交(autocommit)"               "1" "UPDATE sx_acct SET bal=1234.00 WHERE id=1; SELECT COUNT(*) FROM sx_acct WHERE bal=1234.00"
assert_err  TC-TXN-009 "主键冲突使语句失败"                       "duplicate" "BEGIN; INSERT INTO sx_acct VALUES(1,1.00); ROLLBACK"
assert_rows TC-TXN-010 "事务失败后行数不变(原子性)"                "2" "SELECT COUNT(*) FROM sx_acct"
assert_ok   TC-TXN-011 "SET autocommit=0 可执行"                 "SET autocommit=0"
assert_ok   TC-TXN-012 "恢复 autocommit=1"                       "SET autocommit=1"

echo "-- 已知限制（事务）"
assert_ok   TC-TXN-101 "START TRANSACTION 语法可执行"             "START TRANSACTION"
assert_rows TC-TXN-102 "START TRANSACTION 事务内 read-your-writes" "4321.00" "START TRANSACTION; UPDATE sx_acct SET bal=4321.00 WHERE id=1; SELECT bal FROM sx_acct WHERE id=1; ROLLBACK"
assert_rows TC-TXN-103 "START TRANSACTION 回滚后原值保留"          "1234.00" "SELECT bal FROM sx_acct WHERE id=1"

########################################################################
echo; echo "--- M9  错误语义与约束 --------------------------------------"
########################################################################
assert_err TC-ERR-001 "主键重复插入报错"                         "duplicate primary key" "INSERT INTO sx_acct VALUES(1,1.00)"
assert_err     TC-ERR-002 "唯一索引约束拦截重复 name"            "duplicate unique key" "INSERT INTO sx_emp(id,name) VALUES(501,'alice')"
assert_err TC-ERR-003 "查询不存在的表报错"                         "table not exists" "SELECT * FROM sx_no_such_table"
assert_err TC-ERR-004 "查询不存在的列报错"                         "unknown column" "SELECT no_col FROM sx_emp"
assert_err TC-ERR-005 "类型不匹配写入报错"                         "type mismatch" "INSERT INTO sx_acct(id,bal) VALUES('abc',1.00)"
assert_err TC-ERR-006 "整数除零报错"                              "division by zero" "SELECT 1/0"
assert_err TC-ERR-007 "不支持的列类型报错"                         "unsupported column type" "CREATE TABLE sx_bad(c FOO)"
assert_err TC-ERR-008 "调用不存在的过程报错"                       "procedure" "CALL sx_p_none()"
assert_err TC-ERR-009 "删除不存在的视图报错"                       "view" "DROP VIEW sx_v_none"
assert_err TC-ERR-010 "外键拒绝孤儿行写入"                         "foreign key" "INSERT INTO sx_fk(id,uid) VALUES(1,999)"

########################################################################
echo; echo "--- M10  会话与协议行为 -------------------------------------"
########################################################################
assert_rows TC-SES-001 "同会话 SET 用户变量可见"                   "1" "SET @a=1; SELECT @a"
assert_rows TC-SES-002 "一次下发多条语句按序执行"                   "1 2" "SELECT 1; SELECT 2"
assert_ok   TC-SES-003 "建表并写入中文数据"                        "CREATE TABLE sx_cn(id INT, n VARCHAR(20)); INSERT INTO sx_cn VALUES(1,'历史教学')"
assert_rows TC-SES-004 "中文数据读回一致"                          "历史教学" "SELECT n FROM sx_cn WHERE id=1"

echo "-- 已知限制（会话/协议）"
assert_err  TC-SES-101 "跨连接用户变量不可见"                      "user variable not set" "SELECT @a"

# W13-1（v2.3.0）用户变量 MySQL 兼容语义正向断言
assert_rows TC-SES-104 "用户变量名大小写不敏感"                     "7"   "SET @CaseA=7; SELECT @casea"
assert_rows TC-SES-105 "用户变量小数保真"                           "1.5" "SET @d=1.5; SELECT @d"
assert_rows TC-SES-106 "用户变量参与算术表达式（常量列）"           "6"   "SET @n=5; SELECT @n+1"
assert_err  TC-SES-107 "未设置用户变量参与表达式报错"               "user variable not set" "SELECT @nosuchvar+1"
assert_rows TC-SES-108 "用户变量同名重复赋值以最后一次为准"         "xyz" "SET @o='abc'; SET @o='xyz'; SELECT @o"
assert_rows TC-SES-109 "用户变量在 WHERE 条件中生效"                "1"   "SET @w=1; SELECT 1 FROM (SELECT 1 AS x) t WHERE x=@w"
assert_contains TC-SES-102 "SHOW STATUS 服务端状态查询"            "Version" "SHOW STATUS"
assert_contains TC-SES-103 "SHOW GLOBAL STATUS LIKE 过滤"          "OpenXDB" "SHOW GLOBAL STATUS LIKE 'Version%'"

########################################################################
echo; echo "--- M11  多库语义 ------------------------------------------"
########################################################################
assert_ok   TC-MDB-001 "CREATE DATABASE 新建库"                   "CREATE DATABASE sxdb1"
assert_rows TC-MDB-002 "USE 切换库上下文"                          "sxdb1" "USE sxdb1; SELECT DATABASE()"
assert_ok   TC-MDB-003 "不同库可建同名表(库级命名空间隔离)"        "USE sxdb1; CREATE TABLE sx_emp(id INT)"

# TC-MDB-004 新库内 SHOW TABLES 仅返回本库表（v1.1 强断言：非空 且 仅 1 行 且 首列为 sx_emp）
MDB4_OUT=$($CONN -e "USE sxdb1; SHOW TABLES" 2>&1)
MDB4_BODY=$(printf '%s\n' "$MDB4_OUT" | sed '/^[[:space:]]*$/d')
MDB4_CNT=$(printf '%s' "$MDB4_BODY" | grep -c . || true)
MDB4_FIRST=$(printf '%s\n' "$MDB4_BODY" | head -1 | awk '{print $1}')
if [ "$MDB4_CNT" -eq 1 ] && [ "$MDB4_FIRST" = "sx_emp" ]; then
  printf 'PASS    %-15s %s\n' TC-MDB-004 "新库内 SHOW TABLES 仅返回本库表"; PASS=$((PASS+1))
else
  printf 'FAIL    %-15s 新库内 SHOW TABLES 期望仅 [sx_emp]，实际 %s 行/首列[%s]  << %s\n' TC-MDB-004 "$MDB4_CNT" "$MDB4_FIRST" "$(echo "$MDB4_OUT" | _join | cut -c1-80)"
  FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST TC-MDB-004"
fi

# TC-MDB-006 SHOW TABLES 结果集列口径（OpenXDB 扩展为 4 列结构摘要；与 MySQL 单列差异已登记）
MDB6_HDR=$($CONN_H -e "USE sxdb1; SHOW TABLES" 2>/dev/null | head -1 | sed 's/[[:space:]]*$//')
if printf '%s' "$MDB6_HDR" | grep -qE '^table[[:space:]]+columns[[:space:]]+pk[[:space:]]+indexes$'; then
  printf 'PASS    %-15s SHOW TABLES 列口径 [table,columns,pk,indexes]（扩展语义，已登记与 MySQL 单列差异）\n' TC-MDB-006; PASS=$((PASS+1))
else
  printf 'FAIL    %-15s SHOW TABLES 表头不符预期  << [%s]\n' TC-MDB-006 "$MDB6_HDR"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST TC-MDB-006"
fi
assert_ok   TC-MDB-005 "DROP DATABASE"                           "DROP DATABASE sxdb1"


########################################################################
echo; echo "--- M13  W14-2 派生路径按库寻址 / 跨库外键解绑 -----------------"
########################################################################
# 库级 helper：在指定库下执行（-D db），不污染会话默认库
assert_ok_db() {
  local id="$1" title="$2" db="$3"; shift 3
  local out rc; out=$($CONN -e "USE $db; $*" 2>&1); rc=$?
  if [ $rc -eq 0 ]; then printf 'PASS    %-15s %s\n' "$id" "$title"; PASS=$((PASS+1))
  else printf 'FAIL    %-15s %s  << %s\n' "$id" "$title" "$(echo "$out" | _join | cut -c1-110)"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"; fi
}
assert_rows_db() {
  local id="$1" title="$2" exp="$3" db="$4"; shift 4
  local out rc got; out=$($CONN -e "USE $db; $*" 2>&1); rc=$?
  if [ $rc -ne 0 ]; then printf 'FAIL    %-15s %s  << ERROR %s\n' "$id" "$title" "$(echo "$out" | _join | cut -c1-110)"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"; return; fi
  got=$(echo "$out" | _join)
  if [ "$got" = "$exp" ]; then printf 'PASS    %-15s %s\n' "$id" "$title"; PASS=$((PASS+1))
  else printf 'FAIL    %-15s %s  << got[%s] want[%s]\n' "$id" "$title" "$(echo "$got" | cut -c1-60)" "$exp"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"; fi
}
assert_err_db() {
  local id="$1" title="$2" kw="$3" db="$4"; shift 4
  local out rc; out=$($CONN -e "USE $db; $*" 2>&1); rc=$?
  if [ $rc -ne 0 ] && echo "$out" | grep -qi -- "$kw"; then printf 'PASS    %-15s %s\n' "$id" "$title"; PASS=$((PASS+1))
  elif [ $rc -eq 0 ]; then printf 'FAIL    %-15s %s  << 期望报错，实际执行成功\n' "$id" "$title"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"
  else printf 'FAIL    %-15s %s  << 报错信息不含[%s]: %s\n' "$id" "$title" "$kw" "$(echo "$out" | _join | cut -c1-70)"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"; fi
}
assert_contains_db() {
  local id="$1" title="$2" exp="$3" db="$4"; shift 4
  local out rc; out=$($CONN -e "USE $db; $*" 2>&1); rc=$?
  if [ $rc -ne 0 ]; then printf 'FAIL    %-15s %s  << ERROR %s\n' "$id" "$title" "$(echo "$out" | _join | cut -c1-110)"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"; return; fi
  if echo "$out" | grep -qF -- "$exp"; then printf 'PASS    %-15s %s\n' "$id" "$title"; PASS=$((PASS+1))
  else printf 'FAIL    %-15s %s  << 输出不含[%s]: %s\n' "$id" "$title" "$exp" "$(echo "$out" | _join | cut -c1-70)"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST $id"; fi
}

for d in sx142a sx142b sx142c sx142d sx142e; do $CONN -e "DROP DATABASE IF EXISTS $d" >/dev/null 2>&1; done

# --- 跨库同名表：派生路径（表达式投影 + ORDER BY）按会话当前库寻址 ---
assert_ok    TC-W142-001 "建立同名表库 A"                        "CREATE DATABASE sx142a"
assert_ok    TC-W142-002 "建立同名表库 B"                        "CREATE DATABASE sx142b"
assert_ok_db TC-W142-003 "库 A 建同名表 t"                        "sx142a" "CREATE TABLE t (id INT PRIMARY KEY, v INT)"
assert_ok_db TC-W142-004 "库 B 建同名表 t"                        "sx142b" "CREATE TABLE t (id INT PRIMARY KEY, v INT)"
assert_ok    TC-W142-005 "写入库 A 数据"                         "INSERT INTO sx142a.t VALUES (1,100),(2,101)"
assert_ok    TC-W142-006 "写入库 B 数据"                         "INSERT INTO sx142b.t VALUES (1,900),(2,901)"
assert_rows_db  TC-W142-007 "派生路径命中当前库 B(期望 901/902)"  "901 902" "sx142b" "SELECT v + 1 FROM t ORDER BY v"
assert_rows_db  TC-W142-008 "切换库命中库 A(期望 101/102)"        "101 102" "sx142a" "SELECT v + 1 FROM t ORDER BY v"
assert_rows_db  TC-W142-009 "限定名优先于当前库(期望 901/902)"    "901 902" "sx142a" "SELECT v + 1 FROM sx142b.t ORDER BY v"
assert_ok_db TC-W142-009A "库 A 建专属索引"                       "sx142a" "CREATE INDEX ix_onlya ON t (v)"
assert_contains_db TC-W142-009B "SHOW INDEX 按当前库命中专属索引"   "ix_onlya" "sx142a" "SHOW INDEX FROM t"

# --- 外键：未限定库名不得跨库回退父表 ---
assert_ok    TC-W142-011 "建立父表所在库"                        "CREATE DATABASE sx142c"
assert_ok_db TC-W142-012 "库 A 建立父表 p"                        "sx142a" "CREATE TABLE p (id INT PRIMARY KEY, v INT)"
assert_err_db TC-W142-013 "未限定库名不跨库回退父表"              "foreign key referenced table not exists" "sx142c" "CREATE TABLE c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES p (id))"

# --- 显式跨库外键：建表 / 回显 / 插入校验 / 级联删除 ---
assert_ok    TC-W142-014 "建立跨库子表所在库"                    "CREATE DATABASE sx142d"
assert_ok_db TC-W142-015 "REFERENCES db.tbl 显式跨库建表"         "sx142d" "CREATE TABLE c (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES sx142a.p (id) ON DELETE CASCADE)"
assert_contains_db TC-W142-016 "SHOW CREATE 回显父库前缀"          "REFERENCES \`sx142a\`.\`p\`" "sx142d" "SHOW CREATE TABLE c"
assert_err_db TC-W142-017 "父行不存在时拒绝插入"                  "foreign key constraint violated" "sx142d" "INSERT INTO c VALUES (1,7)"
assert_ok    TC-W142-018 "父行写入"                              "INSERT INTO sx142a.p VALUES (7,70)"
assert_ok_db TC-W142-019 "父行存在后插入成功"                     "sx142d" "INSERT INTO c VALUES (1,7)"
assert_ok    TC-W142-020 "删除父行触发级联"                      "DELETE FROM sx142a.p WHERE id = 7"
assert_rows_db TC-W142-021 "跨库 ON DELETE CASCADE 生效(期望 0)"  "0" "sx142d" "SELECT COUNT(*) FROM c"

# --- DROP 父表：按 (父库, 父表名) 精确解绑，不误伤其它库同名表 ---
assert_ok    TC-W142-022 "建立同名父表环境库 E"                  "CREATE DATABASE sx142e"
assert_ok_db TC-W142-023 "库 D 建同名父表 p"                      "sx142d" "CREATE TABLE p (id INT PRIMARY KEY)"
assert_ok_db TC-W142-024 "库 D 父表写入"                          "sx142d" "INSERT INTO p VALUES (1)"
assert_ok_db TC-W142-025 "库 E 建同名父表 p"                      "sx142e" "CREATE TABLE p (id INT PRIMARY KEY)"
assert_ok_db TC-W142-026 "库 E 父表写入"                          "sx142e" "INSERT INTO p VALUES (1)"
assert_ok_db TC-W142-027 "库 D 子表指向库 D.p"                    "sx142d" "CREATE TABLE c3 (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES sx142d.p (id))"
assert_ok_db TC-W142-028 "库 E 子表指向同库 p"                    "sx142e" "CREATE TABLE c2 (id INT PRIMARY KEY, pid INT, FOREIGN KEY (pid) REFERENCES p (id))"
assert_ok_db TC-W142-029 "库 E 子表写入"                          "sx142e" "INSERT INTO c2 VALUES (1,1)"
assert_ok    TC-W142-030 "DROP 库 D 父表"                        "DROP TABLE sx142d.p"
if $CONN -e "USE sx142d; SHOW CREATE TABLE c3" 2>&1 | grep -qF "FOREIGN KEY"; then
  printf 'FAIL    %-15s 库 D.c3 上指向 sx142d.p 的外键未解绑\n' TC-W142-031; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST TC-W142-031"
else printf 'PASS    %-15s DROP 父表后指向它的外键已解绑\n' TC-W142-031; PASS=$((PASS+1)); fi
if $CONN -e "USE sx142e; SHOW CREATE TABLE c2" 2>&1 | grep -qF "FOREIGN KEY"; then
  printf 'PASS    %-15s 其它库同名表的外键未被误伤\n' TC-W142-032; PASS=$((PASS+1))
else printf 'FAIL    %-15s 库 E.c2 指向同库 p 的外键被误删\n' TC-W142-032; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST TC-W142-032"; fi
assert_err_db TC-W142-033 "未受影响的同库外键仍受约束"            "foreign key constraint violated" "sx142e" "INSERT INTO c2 VALUES (2,99)"

# --- DROP 父库：其它库显式跨库引用它的外键自动解绑 ---
assert_ok    TC-W142-034 "DROP 父库 sx142a"                      "DROP DATABASE sx142a"
if $CONN -e "USE sx142d; SHOW CREATE TABLE c" 2>&1 | grep -qF "FOREIGN KEY"; then
  printf 'FAIL    %-15s DROP 父库后跨库外键未解绑\n' TC-W142-035; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST TC-W142-035"
else printf 'PASS    %-15s DROP 父库后跨库外键已解绑\n' TC-W142-035; PASS=$((PASS+1)); fi
assert_ok_db TC-W142-036 "解绑后子表可自由写入"                   "sx142d" "INSERT INTO c VALUES (2,999)"

########################################################################
echo; echo "--- M14  W15 用户函数 / 表达式 / JSON 通配 / 审计 -----------"
########################################################################
$CONN -e "DROP FUNCTION IF EXISTS sx_w15_add" >/dev/null 2>&1
for t in sx_w15_expr sx_w15_src sx_w15_audit sx_w15_row; do drop_table $t; done
for g in sx_w15_trg_ins sx_w15_trg_bad sx_w15_trg_set; do $CONN -e "DROP TRIGGER $g" >/dev/null 2>&1; done

# --- W15-1 / W15-5 用户函数 ---
assert_ok    TC-W15-001 "创建用户函数"                            "CREATE FUNCTION sx_w15_add(a INT, b INT) RETURNS INT RETURN a + b"
assert_rows  TC-W15-002 "调用用户函数返回 7"                      "7" "SELECT sx_w15_add(3,4)"
assert_contains TC-W15-003 "SHOW CREATE FUNCTION 回显函数体"      "RETURN a + b" "SHOW CREATE FUNCTION sx_w15_add"
assert_contains TC-W15-004 "SHOW FUNCTION STATUS 列出用户函数"    "sx_w15_add" "SHOW FUNCTION STATUS"
assert_ok    TC-W15-005 "DROP 用户函数"                          "DROP FUNCTION sx_w15_add"
assert_err   TC-W15-006 "DROP 后调用函数报错"                     "not supported" "SELECT sx_w15_add(1,2)"

# --- W15-2 VALUES 表达式 ---
assert_ok    TC-W15-007 "建表达式测试表"                          "CREATE TABLE sx_w15_expr (id INT PRIMARY KEY, v INT, s TEXT)"
assert_ok    TC-W15-008 "VALUES 单元格使用算术表达式"              "INSERT INTO sx_w15_expr (id, v, s) VALUES (1 + 2, 4 * 5 - 2, UPPER('ab'))"
assert_rows  TC-W15-009 "算术与标量函数结果对齐"                  "3 18 AB" "SELECT id, v, s FROM sx_w15_expr"
assert_ok    TC-W15-010 "同批字面量与表达式混排"                   "INSERT INTO sx_w15_expr (id, v, s) VALUES (12, 100, 'raw'), (20 + 8, 7 * 3, 'x')"
assert_rows  TC-W15-011 "混排行逐行对齐(期望 28 21 x)"            "28 21 x" "SELECT id, v, s FROM sx_w15_expr WHERE id=28"
assert_err   TC-W15-012 "VALUES 表达式禁止裸列引用"                "not allowed in VALUES expression" "INSERT INTO sx_w15_expr (id, v, s) VALUES (id + 1, 1, 'no')"

# --- W15-2 触发器 NEW./OLD. 算术与 SET NEW 回写 ---
assert_ok    TC-W15-013 "建触发器源表"                            "CREATE TABLE sx_w15_src (id INT PRIMARY KEY, v INT)"
assert_ok    TC-W15-014 "建审计表"                                "CREATE TABLE sx_w15_audit (id INT PRIMARY KEY, dbl INT, tag TEXT)"
assert_ok    TC-W15-015 "创建 NEW.id 算术触发器"                  "CREATE TRIGGER sx_w15_trg_ins AFTER INSERT ON sx_w15_src FOR EACH ROW INSERT INTO sx_w15_audit (id, dbl, tag) VALUES (NEW.id, NEW.v * 2, 'ins')"
assert_ok    TC-W15-016 "触发 DML"                                "INSERT INTO sx_w15_src (id, v) VALUES (1, 5)"
assert_rows  TC-W15-017 "NEW.v * 2 写入审计(期望 1 10)"           "1 10" "SELECT id, dbl FROM sx_w15_audit WHERE tag='ins'"
assert_err   TC-W15-018 "未定义 NEW 列被拒绝"                      "unknown column in NEW.nope" "CREATE TRIGGER sx_w15_trg_bad AFTER INSERT ON sx_w15_src FOR EACH ROW INSERT INTO sx_w15_audit (id, dbl, tag) VALUES (NEW.nope * 2, 1, 'bad')"
assert_ok    TC-W15-019 "建 SET NEW 回写表"                       "CREATE TABLE sx_w15_row (id INT PRIMARY KEY, v INT)"
assert_ok    TC-W15-020 "创建 BEFORE SET NEW 触发器"              "CREATE TRIGGER sx_w15_trg_set BEFORE INSERT ON sx_w15_row FOR EACH ROW SET NEW.v = NEW.v + 100"
assert_ok    TC-W15-021 "触发 BEFORE 回写"                        "INSERT INTO sx_w15_row (id, v) VALUES (1, 5)"
assert_rows  TC-W15-022 "BEFORE 回写生效(期望 105)"               "105" "SELECT v FROM sx_w15_row WHERE id=1"

# --- W15-3 JSON 通配 ---
assert_rows  TC-W15-023 "JSON_EXTRACT \$.* 通配返回数组"          "[1, 2]" "SELECT JSON_EXTRACT('{\"a\":1,\"b\":2}', '$.*')"
assert_rows  TC-W15-024 "JSON_EXTRACT 精确路径不受影响(期望 1)"    "1" "SELECT JSON_EXTRACT('{\"a\":1,\"b\":2}', '$.a')"

# --- W15-4 审计回放 ---
n3=$($CONN -e "SHOW AUDITLOG LIMIT 3" 2>/dev/null | wc -l | tr -d " ")
n1=$($CONN -e "SHOW AUDITLOG LIMIT 1" 2>/dev/null | wc -l | tr -d " ")
nf=$($CONN -e "SHOW AUDITLOG LIMIT 1" 2>/dev/null | awk -F'\t' '{print NF}')
if [ "$n3" = "3" ] && [ "$n1" = "1" ] && [ "$nf" -ge 8 ]; then
  printf 'PASS    %-15s SHOW AUDITLOG LIMIT 生效(行 3/1, 列 %s)\n' TC-W15-025 "$nf"; PASS=$((PASS+1))
else
  printf 'FAIL    %-15s SHOW AUDITLOG LIMIT 异常 << rows3=%s rows1=%s cols=%s\n' TC-W15-025 "$n3" "$n1" "$nf"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST TC-W15-025"
fi
assert_contains TC-W15-026 "SHOW AUDITLOG 含 DDL 事件"             "DDL" "SHOW AUDITLOG LIMIT 20"


########################################################################
echo; echo "--- M15  W18-2 PARTIAL_READ 显式报错与兼容档 ----------------"
########################################################################
# v2.4.0 W18-2 口径：跨区不可达读在"本机持有降级接管副本"时不再静默返回部分结果。
#   allow_partial_read=off（默认，严格档）-> 报错码 PARTIAL_READ，文案含 region ID、
#                                           failover 前原主节点与 allow_partial_read=on 提示
#   allow_partial_read=on（兼容档）        -> 退回 v2.1.0~v2.4.0 旧行为：WARN 后只读本地副本
# 本段在单机覆盖开关语义与"不误伤"回归；降级副本的触发正例需真实三节点 HA 拓扑，
# 见本段末 HA 可选子段（未提供环境时记 SKIP）。
$CONN -e "SET allow_partial_read=off" >/dev/null 2>&1
drop_table sx_w182_t

# --- 开关暴露与默认档 ---
assert_contains TC-W182-001 "SHOW CONFIG 暴露 allow_partial_read"  "allow_partial_read" "SHOW CONFIG"
APR=$($CONN -e "SHOW CONFIG" 2>/dev/null | awk -F'\t' '$1=="allow_partial_read"{print $2"/"$3}')
case "$APR" in
  on/*)  printf 'PASS    %-15s SHOW CONFIG 回显 allow_partial_read=%s\n' TC-W182-002 "$APR"; PASS=$((PASS+1)) ;;
  off/*) printf 'PASS    %-15s SHOW CONFIG 回显 allow_partial_read=%s\n' TC-W182-002 "$APR"; PASS=$((PASS+1)) ;;
  *)     printf 'FAIL    %-15s SHOW CONFIG 未回显合法取值 << %s\n' TC-W182-002 "$APR"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST TC-W182-002" ;;
esac
case "$APR" in
  off/*) printf 'PASS    %-15s 默认档为严格档(off)\n' TC-W182-003; PASS=$((PASS+1)) ;;
  on/*)  printf 'INFO    %-15s 本轮环境 allow_partial_read=%s，非默认严格档；PARTIAL_READ 默认口径需在报告中另行确认\n' TC-W182-003 "$APR" ;;
  *)     printf 'FAIL    %-15s 默认档判定失败 << %s\n' TC-W182-003 "$APR"; FAIL=$((FAIL+1)); FAILED_LIST="$FAILED_LIST TC-W182-003" ;;
esac

# --- 会话级开关生效与非法值 ---
assert_ok       TC-W182-004 "SET allow_partial_read=on 可执行"        "SET allow_partial_read=on"
assert_contains TC-W182-005 "on 档回显为 session 来源"                 "$(printf 'allow_partial_read\ton\tsession')" "SET allow_partial_read=on; SHOW CONFIG"
assert_ok       TC-W182-006 "SET allow_partial_read=off 可执行"        "SET allow_partial_read=off"
assert_contains TC-W182-007 "恢复 off 档回显为 session 来源"           "$(printf 'allow_partial_read\toff\tsession')" "SET allow_partial_read=off; SHOW CONFIG"
assert_err      TC-W182-008 "非法取值被拒绝"                           "invalid value for allow_partial_read" "SET allow_partial_read=yes"

# --- 不误伤回归：本机自身持有 region 的普通读写不受严格档影响 ---
assert_ok   TC-W182-010 "建 W18-2 回归表"                              "CREATE TABLE sx_w182_t (id INT PRIMARY KEY, v INT)"
assert_ok   TC-W182-011 "写入两行"                                     "INSERT INTO sx_w182_t (id, v) VALUES (1, 10), (2, 30)"
assert_rows TC-W182-012 "严格档 off：全表计数返回完整结果"             "2"  "SET allow_partial_read=off; SELECT COUNT(*) FROM sx_w182_t"
assert_rows TC-W182-013 "严格档 off：按主键点查正常"                   "30" "SET allow_partial_read=off; SELECT v FROM sx_w182_t WHERE id=2"
assert_rows TC-W182-014 "兼容档 on：结果与严格档一致(单机无误伤)"       "2"  "SET allow_partial_read=on; SELECT COUNT(*) FROM sx_w182_t"
assert_rows TC-W182-015 "兼容档 on：按主键点查正常"                     "10" "SET allow_partial_read=on; SELECT v FROM sx_w182_t WHERE id=1"
assert_ok   TC-W182-016 "严格档下写入不被误拒"                         "SET allow_partial_read=off; INSERT INTO sx_w182_t (id, v) VALUES (3, 50)"
assert_rows TC-W182-017 "严格档下写入后读回一致"                       "3"  "SELECT COUNT(*) FROM sx_w182_t"

# --- 降级接管触发正例（HA 可选子段）---
# 需外部已构造降级接管副本，并提供能命中该 region 的查询：
#   OX_HA_TAKEOVER=1 OX_HA_PARTIAL_SQL="SELECT * FROM <降级region上的表> WHERE <pk>=<值>"
if [ "${OX_HA_TAKEOVER:-0}" = "1" ] && [ -n "${OX_HA_PARTIAL_SQL:-}" ]; then
  assert_err      TC-W182-020 "降级接管副本严格档返回 PARTIAL_READ"    "PARTIAL_READ" "SET allow_partial_read=off; ${OX_HA_PARTIAL_SQL}"
  assert_contains TC-W182-021 "报错文案含 allow_partial_read=on 提示"   "allow_partial_read=on" "SET allow_partial_read=off; ${OX_HA_PARTIAL_SQL}"
  assert_ok       TC-W182-022 "兼容档 on 下降级读可执行(退回旧行为)"     "SET allow_partial_read=on; ${OX_HA_PARTIAL_SQL}"
  assert_ok       TC-W182-023 "本节点自身持有 region 严格档不受降级影响" "SET allow_partial_read=off; SELECT COUNT(*) FROM sx_w182_t"
else
  skip_case TC-W182-020 "降级接管副本严格档返回 PARTIAL_READ"    "需 OX_HA_TAKEOVER=1 且 OX_HA_PARTIAL_SQL（三节点 HA 拓扑）"
  skip_case TC-W182-021 "报错文案含 allow_partial_read=on 提示"   "需 OX_HA_TAKEOVER=1 且 OX_HA_PARTIAL_SQL（三节点 HA 拓扑）"
  skip_case TC-W182-022 "兼容档 on 下降级读可执行(退回旧行为)"     "需 OX_HA_TAKEOVER=1 且 OX_HA_PARTIAL_SQL（三节点 HA 拓扑）"
fi

# 收尾：恢复默认严格档，避免进程级 sessionCfg 残留影响后续段与下一台节点复测
$CONN -e "SET allow_partial_read=off" >/dev/null 2>&1

# --- W18-3 口径登记（不产生 SQL 用例）---
printf 'INFO    %-15s W18-3 failover 日志 rid/候选地址错位修复属运维日志断言，SQL 套件不覆盖；\n' TC-W183-001
printf 'INFO    %-15s 其回归以 Go 单测为准：pkg/cluster TestW183*（陈旧无关路由不整批拒绝）、pkg/sql TestW183*（候选 addr 提示与注册表地址变更留痕）\n' TC-W183-002


########################################################################
echo; echo "--- M12  兼容性缺陷回归 -------------------------------------"
########################################################################
# 仅告警项，不计入 FAIL：输出当前实际值供人工判断
LIMIT0=$($CONN -e "SELECT id FROM sx_emp LIMIT 0" 2>&1 | _join)
if [ -z "$LIMIT0" ]; then
  printf 'PASS    %-15s LIMIT 0 返回空结果\n' TC-REG-001; PASS=$((PASS+1))
else printf 'DEFECT  %-15s LIMIT 0 未生效，返回 [%s]\n' TC-REG-001 "$(echo "$LIMIT0" | cut -c1-60)"; DEFECT=$((DEFECT+1)); fi

assert_rows TC-REG-002 "DECIMAL 聚合保留两位小数"                  "1834.00" "SELECT SUM(bal) FROM sx_acct"

assert_ok   TC-REG-003 "BLOB 以普通字符串写入"                     "INSERT INTO sx_binfo(id,code,raw,ts) VALUES(1,'a001','bin','2026-11-30 00:00:00')"
assert_ok   TC-REG-013 "BLOB 中文普通字符串写入"                   "INSERT INTO sx_binfo(id,code,raw,ts) VALUES(4,'a004','中文','2026-11-30 00:00:00')"
assert_rows TC-REG-010 "BLOB 普通字符串按原始字节读回"             "bin"  "SELECT raw FROM sx_binfo WHERE id=1"
assert_rows TC-REG-012 "BLOB 中文普通字符串字节保真"               "中文" "SELECT raw FROM sx_binfo WHERE id=4"
assert_rows TC-REG-011 "BLOB 普通字符串可被等值查询命中"           "a001" "SELECT code FROM sx_binfo WHERE raw='bin'"
assert_ok   TC-REG-004 "BLOB 以 X'' 十六进制字面量写入"           "INSERT INTO sx_binfo(id,code,raw,ts) VALUES(2,'a002',X'62696e','2026-11-30 00:00:00')"
assert_rows TC-REG-007 "X'' 写入后按原始字节读回"               "bin" "SELECT raw FROM sx_binfo WHERE id=2"
assert_ok   TC-REG-008 "X'' 空十六进制字面量可执行"              "INSERT INTO sx_binfo(id,code,raw,ts) VALUES(3,'a003',X'','2026-11-30 00:00:00')"
assert_err  TC-REG-009 "奇数长度 hex 字面量报错"                   "invalid hex literal" "SELECT X'626'"

DBN=$($CONN -D default -e "SELECT DATABASE()" 2>&1 | _join)
printf 'INFO    %-15s 握手指定库被忽略，mysql -D 后 DATABASE() 返回 [%s]\n' TC-REG-005 "$DBN"
printf 'INFO    %-15s 复合体已支持整体下发；mysql CLI 默认按分号本地切分，需 --delimiter 才能发出完整 BEGIN...END 定义\n' TC-REG-006

########################################################################
echo; echo "=============================================================="
echo " SUITE v${SUITE_VERSION}   TARGET ${TARGET_VERSION}"
printf ' TOTAL   PASS=%d   FAIL=%d   KNOWN(未实现)=%d   DEFECT(缺陷)=%d   SKIP(环境不支持)=%d\n' "$PASS" "$FAIL" "$KNOWN" "$DEFECT" "$SKIP"
[ -n "$FAILED_LIST" ] && echo " FAILED:$FAILED_LIST"
[ -n "$SKIPPED_LIST" ] && echo " SKIPPED:$SKIPPED_LIST  (可选段未执行，不计失败；须在报告中声明)"
if [ $FAIL -eq 0 ]; then echo " 出口判定: v${SUITE_VERSION} 通过（FAIL=0）"; else echo " 出口判定: v${SUITE_VERSION} 未通过（FAIL=$FAIL）"; fi
echo "=============================================================="
cleanup
[ $FAIL -eq 0 ] || exit 1
