package sql

import (
	"encoding/json"
	"strings"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// ViewMeta 视图元数据：名称 + 定义（SELECT AST）。
// 定义以 SelectStmt JSON 持久化，查询展开时反序列化为独立副本执行，
// 避免多个查询共享同一 AST 造成状态污染。
type ViewMeta struct {
	Name   string      `json:"name"`
	Select *SelectStmt `json:"select"`
	// v2.4.0 W16-1 视图按库寻址：DB 记录视图所属库，Name 只存裸名。
	// 字段 omitempty，旧视图目录（无 db）反序列化后按 defaultDB 归属，
	// 与 v2.3.0 之前「全局唯一视图名」的既有数据语义一致，不损坏数据。
	DB string `json:"db,omitempty"`
	// v1.19.0 A1 可更新视图：CREATE VIEW 时静态判定并持久化，写语句据此把
	// 视图目标重写为基表（见 updatable_view.go）。字段全部 omitempty，
	// 保证旧视图目录（无这些字段）反序列化后按「不可更新」处理且不损坏数据。
	Updatable          bool              `json:"updatable,omitempty"`
	NotUpdatableReason string            `json:"not_updatable_reason,omitempty"`
	BaseTable          string            `json:"base_table,omitempty"`
	ColumnMap          map[string]string `json:"column_map,omitempty"`
	ColumnOrder        []string          `json:"column_order,omitempty"`
	// v1.19.0 A2 WITH CHECK OPTION：CheckOption 记录 ""/"CASCADED"/"LOCAL"；
	// CheckCond 是视图定义 WHERE 的「基表列名」规范化副本（限定名已剥离），
	// 供 INSERT / UPDATE 经视图写入时对新行求值。同样 omitempty，旧视图目录
	// 反序列化后为空 = 无约束，行为与 A1 一致。
	CheckOption string `json:"check_option,omitempty"`
	CheckCond   *Where `json:"check_cond,omitempty"`
}

// viewsKey 视图目录键。
var viewsKey = []byte("m:views")

// loadViews 读取视图目录。
func loadViews(get func(key []byte) ([]byte, error)) ([]*ViewMeta, error) {
	raw, err := get(viewsKey)
	if err != nil {
		if err == storage.ErrNotFound {
			return nil, nil
		}
		return nil, err
	}
	if raw == nil || len(raw) == 0 {
		return nil, nil
	}
	var views []*ViewMeta
	if err := json.Unmarshal(raw, &views); err != nil {
		return nil, &SQLError{Msg: "corrupted view catalog"}
	}
	return views, nil
}

// saveViews 序列化视图目录。
func saveViews(views []*ViewMeta) ([]byte, error) {
	return json.Marshal(views)
}

// viewDBOf 取视图所属库。v2.4.0 之前的视图目录没有 db 字段，
// 统一按 defaultDB 归属；空串主键视为 defaultDB 与其它目录口径一致。
func viewDBOf(v *ViewMeta) string {
	if v == nil || v.DB == "" {
		return defaultDB
	}
	return v.DB
}

// findViewInDB 按 (库, 裸名) 精确查找视图，不跨库回退同名视图。
func findViewInDB(views []*ViewMeta, db, name string) *ViewMeta {
	if name == "" {
		return nil
	}
	if db == "" {
		db = defaultDB
	}
	for _, v := range views {
		if v.Name == name && viewDBOf(v) == db {
			return v
		}
	}
	return nil
}

// findViewInStmt 把语句中的视图名（允许 db.tbl 库限定）解析为视图元数据。
// 未限定库名取会话当前库；限定库名只在目标库内查找，不跨库回退。
func findViewInStmt(sess *Session, views []*ViewMeta, name string) *ViewMeta {
	db, obj := splitDBNames(sess, name)
	if obj == "" {
		return nil
	}
	return findViewInDB(views, db, obj)
}

// splitDBNames 把对象名拆成 (库, 裸名)：未限定库名时取会话当前库
// （会话无当前库则 defaultDB）；限定名中出现第二段点号视为非法，返回空裸名。
func splitDBNames(sess *Session, name string) (string, string) {
	db := defaultDB
	if sess != nil && sess.CurrentDB != "" {
		db = sess.CurrentDB
	}
	obj := name
	if i := strings.IndexByte(name, '.'); i >= 0 {
		db, obj = name[:i], name[i+1:]
		if obj == "" || strings.Contains(obj, ".") {
			return db, ""
		}
	}
	return db, obj
}

// cloneSelect 深拷贝 SELECT AST（JSON 往返），供视图定义展开使用。
func cloneSelect(s *SelectStmt) (*SelectStmt, error) {
	b, err := json.Marshal(s)
	if err != nil {
		return nil, err
	}
	var out SelectStmt
	if err := json.Unmarshal(b, &out); err != nil {
		return nil, err
	}
	return &out, nil
}

// viewRefNames 收集 SELECT 定义中引用的全部表/视图名（FROM + JOIN + 嵌套子查询）。
func viewRefNames(s *SelectStmt) []string {
	var names []string
	seen := map[string]bool{}
	add := func(n string) {
		if n != "" && !seen[n] {
			seen[n] = true
			names = append(names, n)
		}
	}
	if s == nil {
		return names
	}
	if s.From != "" {
		add(s.From)
	}
	if s.Subquery != nil {
		for _, n := range viewRefNames(s.Subquery) {
			add(n)
		}
	}
	for i := range s.Joins {
		jc := &s.Joins[i]
		if jc.Table != "" {
			add(jc.Table)
		}
		if jc.Subquery != nil {
			for _, n := range viewRefNames(jc.Subquery) {
				add(n)
			}
		}
	}
	return names
}

// checkViewCycle 创建视图时的循环引用静态防护：
// 新视图定义直接引用自身，或经由已存在的视图链间接引用自身（A→B→A），均报错。
// db 是待创建视图所属库，定义内未限定库名的引用按同库解析（v2.4.0 W16-1）。
func checkViewCycle(views []*ViewMeta, db, name string, stmt *SelectStmt) error {
	if db == "" {
		db = defaultDB
	}
	// 引用名解析：未限定库名按视图自身库，限定名按显式库且不做跨库回退。
	resolve := func(n string) (string, string) {
		ndb, obj := splitDBNames(nil, n)
		if !strings.Contains(n, ".") {
			ndb = db
		}
		return ndb, obj
	}
	for _, n := range viewRefNames(stmt) {
		ndb, obj := resolve(n)
		if obj == name && ndb == db {
			return &SQLError{Msg: "cyclic view reference: " + name + " references itself"}
		}
	}
	visited := map[string]bool{}
	var dfs func(vdb, vn string) error
	dfs = func(vdb, vn string) error {
		key := vdb + "." + vn
		if visited[key] {
			return nil
		}
		visited[key] = true
		v := findViewInDB(views, vdb, vn)
		if v == nil || v.Select == nil {
			return nil
		}
		for _, n := range viewRefNames(v.Select) {
			ndb, obj := splitDBNames(nil, n)
			if !strings.Contains(n, ".") {
				ndb = viewDBOf(v)
			}
			if obj == name && ndb == db {
				return &SQLError{Msg: "cyclic view reference: " + name + " depends on " + vn}
			}
			if err := dfs(ndb, obj); err != nil {
				return err
			}
		}
		return nil
	}
	for _, n := range viewRefNames(stmt) {
		ndb, obj := resolve(n)
		if err := dfs(ndb, obj); err != nil {
			return err
		}
	}
	return nil
}

// viewSummary 渲染视图定义摘要（SHOW VIEWS 展示用）。
func viewSummary(s *SelectStmt) string {
	if s == nil {
		return ""
	}
	cols := make([]string, len(s.Columns))
	for i, c := range s.Columns {
		if c.Raw != "" {
			cols[i] = c.Raw
		} else {
			cols[i] = c.Name
		}
	}
	out := "SELECT " + strings.Join(cols, ", ")
	if s.From != "" {
		out += " FROM " + s.From
	}
	return out
}

// repairViewOwner 把缺少库归属的存量视图 / 物化视图条目归属到 target 库
// （v2.4.0 W16-3 升级路径，供 REPAIR VIEW OWNER 使用）。
//
// 只处理 DB 为空的条目——v2.4.0 之前写入的目录没有库字段，运行期一律按
// default 归属；显式带库归属的条目不动，因此该操作幂等。物化视图的影子表
// （与物化视图同名、原属 default 的表）同步迁移，否则刷新时按新库定位影子表
// 会失败。
//
// 所有冲突检查先于任何修改：目标库已有同名视图 / 物化视图 / 表即整体失败，
// 不会留下半迁移状态。调用方负责持锁、落盘与事务提交。
func repairViewOwner(views []*ViewMeta, mvs []*MatViewMeta, tabs []*TableMeta, target string) (int, int, int, error) {
	if strings.TrimSpace(target) == "" {
		return 0, 0, 0, &SQLError{Msg: "REPAIR VIEW OWNER requires a database name"}
	}
	// 冲突预检。
	for _, v := range views {
		if v == nil || v.DB != "" {
			continue
		}
		if findViewInDB(views, target, v.Name) != nil {
			return 0, 0, 0, &SQLError{Msg: "repair view owner conflict: view " + v.Name + " already exists in database " + target}
		}
	}
	for _, m := range mvs {
		if m == nil || m.DB != "" {
			continue
		}
		for _, other := range mvs {
			if other != nil && other.Name == m.Name && mvDBOf(other) == target {
				return 0, 0, 0, &SQLError{Msg: "repair view owner conflict: materialized view " + m.Name + " already exists in database " + target}
			}
		}
		if findTableInDB(tabs, target, m.Name) != nil {
			return 0, 0, 0, &SQLError{Msg: "repair view owner conflict: table " + m.Name + " already exists in database " + target}
		}
	}
	repairedViews, repairedMVs, repairedShadow := 0, 0, 0
	for _, v := range views {
		if v == nil || v.DB != "" {
			continue
		}
		v.DB = target
		repairedViews++
	}
	for _, m := range mvs {
		if m == nil || m.DB != "" {
			continue
		}
		m.DB = target
		repairedMVs++
		// 存量影子表同样无库归属（按 default 归属），按 (default, 名) 精确
		// 定位，避免误迁移其他库里同名的普通表。
		if shadow := findTableInDB(tabs, defaultDB, m.Name); shadow != nil {
			shadow.DB = target
			repairedShadow++
		}
	}
	return repairedViews, repairedMVs, repairedShadow, nil
}
