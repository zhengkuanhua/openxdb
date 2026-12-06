package sql

import (
	"strconv"
	"strings"
	"sync"

	"github.com/zhengkuanhua/openxdb/pkg/txn"
)

// userVarKey 归一化用户变量名作为会话内 map 键（v2.3.0 W13-1）。
// MySQL 语义：用户变量名大小写不敏感（@@lower_case_table_names 无关），
// SET @A=1 之后 SELECT @a 可见；同时统一补齐 "@" 前缀，兼容少数不带
// 前缀的内部调用点。会话隔离由 userVars 挂在 Session 上天然保证：每个
// TCP 连接一个 Session，互不可见。
func userVarKey(name string) string {
	n := strings.TrimSpace(name)
	if n == "" {
		return n
	}
	if !strings.HasPrefix(n, "@") {
		n = "@" + n
	}
	return strings.ToLower(n)
}

// userVarNumberText 把带指数的数字字面量规整为普通十进制文本
// （1e3 → 1000，1.5e-2 → 0.015）；非指数形态原样返回。
func userVarNumberText(txt string) string {
	if !strings.ContainsAny(txt, "eE") {
		return txt
	}
	f, err := strconv.ParseFloat(txt, 64)
	if err != nil {
		return txt
	}
	return strconv.FormatFloat(f, 'f', -1, 64)
}

// userVarDecimalScale 取数字字面量的小数位，作为 DECIMAL 用户变量的 scale
// （SET @d=1.5 → scale 1；无小数点时回退默认 decScale）。
func userVarDecimalScale(txt string) int {
	txt = userVarNumberText(txt)
	dot := strings.IndexByte(txt, '.')
	if dot < 0 {
		return decScale
	}
	n := len(txt) - dot - 1
	if n <= 0 || n > maxDecScale {
		return decScale
	}
	return n
}

// Session 会话对象：承载会话级显式事务状态与快照版本。
//
// 并发模型：服务端（pkg/server）每 TCP 连接创建一个 Session，连接内
// 串行执行、跨连接并行；SQL 层 autocommit 语句不使用显式事务状态，
// 各自构造独立临时事务，天然可并发。
//
// v1.16.0 C3 例外：引擎层只读 SELECT 批接口 ExecuteBatchAsSession 在
// 判定通过后会在同一会话上并发执行多条只读 SELECT（语句级并行 + 按序
// 重组）。该路径仅包含无用户变量、非 Serializable 的纯只读 SELECT，
// 事务快照共享 / autocommit 独立临时事务下读路径均为只读，会话锁内
// 状态（inTx/curTx/stmtBeginTS）的临界区短且只读，故安全；批内不含
// 写语句与会话状态变更。除该专用批路径外，同一 Session 仍不得被多个
// goroutine 并发使用（连接内串行语义）。
//
// 兼容性：旧 API（Engine.Execute / ExecuteAs 等单会话调用方，含 CLI、
// 既有测试与 sql_bench）使用 Executor 内置的全局会话 globalSess，
// 行为与旧版完全一致（显式事务状态全局共享，无并发隔离要求）。
type Session struct {
	mu sync.Mutex

	// T39 会话级当前库（USE 切换；空串按 default 处理，存量兼容）。
	CurrentDB string

	// v2.1.0 H5：会话用户（USER()/CURRENT_USER()/SESSION_USER() 等会话
	// 信息函数的求值来源）。鉴权态由 pkg/server 连接握手持有，SQL 层不
	// 存凭据；执行入口 ExecuteTextAsSession 每条语句把调用方 user 写入
	// 此处，仅用于会话信息函数展示，不参与权限判定（权限仍由
	// checkPrivilege(stmt, user) 用参数校验）。独立 userMu 而非 mu：
	// 求值发生在投影热路径，避免与事务/快照状态锁争用。
	userMu  sync.RWMutex
	curUser string

	// v2.1.4 W4：CONNECTION_ID() 的会话标识。取值由 AssignConnID 惰性分配
	// （进程内单调递增），0 表示"尚未分配"——未经过执行入口的内部会话
	// （如测试直接构造、物化视图刷新等）不会凭空拿到别人的 ID。该字段
	// 只读使用，不加锁：分配发生在语句执行前的单 goroutine 段内，与
	// curUser 的写入点同源（连接内串行语义）。
	connID int64

	// 显式事务状态（BEGIN 后置位，COMMIT/ROLLBACK 复位）。
	inTx  bool
	curTx txn.Txn
	// forcedTx 内部透传事务（v1.9.0 物化视图刷新）：refreshMatViewRec
	// 全量重算 SELECT 期间临时挂载当前刷新事务，使内部 execSelect 复用
	// 同一事务读取依赖 MV 在同一事务内已写入的增量，避免读到旧快照。
	// 仅覆盖 execSelect 调用窗口，挂载期间 autocommit 视为 false。
	forcedTx txn.Txn
	// M8 快照隔离版本：curBeginTS 为显式事务 BEGIN 时获取的快照版本；
	// stmtBeginTS 为 autocommit 语句首次读时惰性获取的语句快照版本
	// （每条语句独立，显式事务内不重置）。
	curBeginTS  uint64
	stmtBeginTS uint64
	// v1.16.0 C6：autocommit 只读共享快照窗口。sharedROTx 为连续
	// autocommit 只读 SELECT 之间复用的临时只读事务（持有 RocksDB
	// 快照，免逐语句 tm.Begin/Snapshot/Release 固定开销，延迟隐藏）；
	// batchExec 标记 C3 批接口（ExecuteBatchAsSession）并行执行段——
	// 批内语句禁止进入共享窗口，保持"批内每条独立临时事务 + 独立
	// 快照"语义（见 ro_batch.go）。窗口仅覆盖 autocommit 只读 SELECT，
	// 显式事务边界与错误传播语义不变（写语句/事务控制/不可共享语句
	// 关闭窗口后恢复独立快照）。
	sharedROTx txn.Txn
	batchExec  bool
	// stmtTopLevel 标记当前 execStmt 分发的语句是否为顶层 SELECT（SelectStmt）。
	// 共享窗口仅对顶层 autocommit 只读 SELECT 开放；executor 内部触发的
	// SELECT（INSERT...SELECT 子查询、物化视图重算、存储过程/触发器展开、
	// VIEW 展开等）一律视为非顶层，禁止开窗/复用窗口，保证内部读使用
	// 独立快照（如 REFRESH 重算必须读到最新已提交数据）。
	// 同一 Session 串行执行，仅 execStmt 入口写、resetStmtSnapshot/
	// execSelect 持锁读；C3 批接口并行段各 goroutine 加锁写，无数据竞争。
	stmtTopLevel bool
	// sharedROSeq 记录共享窗口打开时刻的全局提交序列（txn.CommitSeqProvider）。
	// 窗口复用前比对当前序列，窗口期间发生对外可见提交（其他连接写提交/
	// 2PC 参与方提交）即关闭窗口重新取快照，保持 autocommit 写后读语义。
	sharedROSeq uint64
	// M18-A 显式事务 ID：BEGIN 时生成，COMMIT/ROLLBACK 清零；
	// 随 QUERY_REQ 等集群帧跨节点传播（事务上下文），供参与者识别
	// 写请求所属会话事务；空串表示无显式事务上下文（零回归）。
	curTxID string
	// M19 显式事务写锁：heldLocks 为事务内写语句（UPDATE）持有的行锁/表锁
	// 解锁闭包，COMMIT/ROLLBACK 统一释放，覆盖"读旧值→提交"全临界区，
	// 防止后事务在前事务未提交时读旧值覆盖写（丢更新）；heldLockKeys 记录
	// 已持有的 key 防重入（事务内多次写同一行不自锁）。
	heldLocks    []func()
	heldLockKeys map[string]bool
	// P0-1 显式事务跨 region 写（2PC 暂存）：pendingLocal 累积事务内全部
	// 本地写 ops（供 COMMIT 时 CoordRecord.LocalOps 恢复重放与版本记录登记）；
	// pendingRemote 按归属节点分组累积远端写 ops，COMMIT 时统一 PREPARE→
	// COMMIT，ROLLBACK 时直接丢弃（未 PREPARE 前远端无任何状态）。
	// 仅显式事务内写语句成功路径末尾挂载，事务结束（COMMIT/ROLLBACK/
	// 会话复位）统一清空。
	pendingLocal  []kvOp
	pendingRemote map[string][]kvOp
	// v1.19.0 D4 保存点水位：与事务层保存点一一对应，记录登记时刻
	// pendingLocal 长度与各节点 pendingRemote 长度。ROLLBACK TO 时按
	// 水位截断两份暂存，使 2PC 提交写集与本地事务层写集前缀一致
	// （见 executor.rollbackToSavepointTx）；RELEASE / 事务结束同步清理。
	spPending []savepointPending
	// 递归防护深度：triggerDepth 防触发器无限递归；
	// procDepth 防存储过程嵌套展开。
	triggerDepth int
	// v1.8.0 同键递归栈：记录本调用链上已触发的 (timing\x00event\x00table) 键，
	// 命中即整批抑制（直接递归 / 同键链式互触发），防死循环；跨键链式深度由
	// Executor.triggerMaxDepth 控制。
	triggerStack []string
	// v1.17.0 D1.2 autocommit 写 pipeline：deferWrite 为会话级延迟持久化
	// 标记。服务端 REPLSession 收集到连续 autocommit 写语句批时置位（批尾
	// 复位），executor 在 getTx 为批内每条写语句创建临时事务后据此置事务级
	// SetDeferSync(true)——该事务 Commit 跳过 WAL SyncUpTo，批尾统一
	// FlushWritePipeline 刷盘。仅批内写语句事务受影响；显式事务/常规路径
	// 标记为 false 保持逐事务 SyncUpTo（零回归）。同一 Session 连接内串行
	// 执行（读写在批收集 goroutine 与执行 goroutine 间经会话锁传递）。
	deferWrite bool
	procDepth    int
	// M18：prepared statement（名称→SQL 文本，会话级）。
	prepared map[string]string
	// M18：用户变量（@name→值，会话级；SET @a=... 写入，SELECT @a 读取）。
	userVars map[string]Value
	// P2-13 隔离级别：isolation 会话级默认（SET SESSION TRANSACTION
	// ISOLATION LEVEL 修改）；nextTxIso 为语句级下一事务级别（SET TRANSACTION
	// ISOLATION LEVEL 设置，BEGIN 时消费并复位 nextTxIsoSet）；txIso 为当前
	// 事务实际级别（BEGIN 时确定，COMMIT/ROLLBACK 复位为 IsoSnapshot）。
	isolation    IsoLevel
	nextTxIso    IsoLevel
	nextTxIsoSet bool
	txIso        IsoLevel
	// P2-13 Serializable 分布式远端读集：跨节点读（GetRemote/ScanRemote）
	// 返回的行 key 不走本地 txn.Get/Scan，无法由 txn 层 readSet 记录，
	// 提交时作为 extraRead 并入读集参与 rw-antidependency 检测。
	serialRemoteReads map[string]bool
	// v1.19.0 D5 递归 CTE 语句级作用域栈：每条语句执行期间压入本语句
	// 物化出的递归 CTE 结果（名→Rel），执行结束出栈。嵌套 SELECT（子查询、
	// 派生表、JOIN 右端）按栈顶向下查找，使递归结果在整条语句内可见；
	// 栈随语句结束清空，不跨语句泄漏。非递归 CTE 不进本栈（仍走宏展开）。
	recCTEScopes []map[string]*Rel
}

// NewSession 创建独立会话。服务端每 TCP 连接调用一次；
// 同一 Session 不应被多个 goroutine 同时使用（连接内串行语义）；
// v1.16.0 C3 引擎层只读 SELECT 批接口（ExecuteBatchAsSession）是唯一
// 例外：判定通过后批内并发执行多条纯只读 SELECT，见 Session 并发模型注释。
func (e *Executor) NewSession() *Session {
	return &Session{
		prepared:  map[string]string{},
		userVars:  map[string]Value{},
		isolation: IsoSnapshot, // P2-13：会话级默认快照隔离
		CurrentDB: defaultDB,   // T39：新会话默认库为 default（存量兼容）
	}
}

// closeSharedROTxLocked 关闭 C6 共享快照窗口并释放窗口事务（RocksDB
// 快照）。调用方须持 s.mu。窗口已关（sharedROTx==nil）时为空操作。
// 用于：不可共享语句入口（resetStmtSnapshot）、共享语句出错（exitShared
// ROWindow）、会话异常复位（resetSessionTxState）、TSO 重装配（SetTSO）、
// 连接结束（ReleaseAutoResources）。
func (s *Session) closeSharedROTxLocked() {
	if s.sharedROTx != nil {
		_ = s.sharedROTx.Rollback()
		s.sharedROTx = nil
	}
}

// ReleaseAutoResources 释放会话持有的自动资源（v1.16.0 C6）：关闭
// autocommit 只读共享快照窗口（窗口事务/快照）。服务端连接结束
// （REPLSession 退出）时调用，避免窗口事务与 RocksDB 快照泄漏。
func (s *Session) ReleaseAutoResources() {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.closeSharedROTxLocked()
}

// savepointPending 保存点登记时刻的 2PC 暂存水位（v1.19.0 D4）。
// local 为 pendingLocal 长度；remote 记录各远端节点 pendingRemote 长度。
// ROLLBACK TO 时按水位截断两份暂存，使跨节点提交写集与本地事务层写集
// 保持同一前缀；同名保存点覆盖时旧水位一并替换。
type savepointPending struct {
	name   string
	local  int
	remote map[string]int
}

// InTx 返回会话当前是否处于显式事务内（BEGIN 后 true，COMMIT/ROLLBACK 复位）。
// v1.14.0 P0 服务端只读 SELECT 并行路径用于判定 autocommit 状态（显式事务
// 内的 SELECT 保持串行语义）。线程安全：内部经会话锁读取。
func (s *Session) InTx() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.inTx
}

// SetDeferWrite 设置会话 autocommit 写 pipeline 延迟持久化标记（v1.17.0
// D1.2）。服务端 REPLSession 写批收集期置位、批尾复位；executor 为批内
// 写语句创建事务时经 DeferWrite 读取。线程安全（经会话锁）。
func (s *Session) SetDeferWrite(enabled bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.deferWrite = enabled
}

// DeferWrite 返回会话 autocommit 写 pipeline 延迟持久化标记当前值
// （v1.17.0 D1.2）。线程安全（经会话锁）。
func (s *Session) DeferWrite() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.deferWrite
}
