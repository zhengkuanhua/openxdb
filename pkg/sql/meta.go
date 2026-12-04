package sql

import (
	"bytes"
	"encoding/binary"
	"encoding/json"
	"strings"

	"github.com/zhengkuanhua/openxdb/pkg/storage"
)

// 表元数据与 Key 编码（开发手册 §3.2：Key 编码 / §7：MetaFile）。
// M1 简化：表元数据作为单一 meta 键（m:tables）存于存储，经 WAL 原子持久化；
// 行键 s{tableID:8B}{pk}（无 region/版本前缀，M3/T6 演进时外层追加）。

// TableMeta 表结构元数据。
type TableMeta struct {
	ID          uint64       `json:"id"`
	Name        string       `json:"name"`
	DB          string       `json:"db,omitempty"` // 归属数据库（空 = default，兼容存量数据）
	Columns     []ColumnDef  `json:"columns"`
	PK          string       `json:"pk"`
	PKCols      []string     `json:"pk_cols,omitempty"` // 复合主键全列（空 = 单列主键 PK）
	Indexes     []IndexMeta  `json:"indexes,omitempty"`
	ForeignKeys []ForeignKey `json:"foreign_keys,omitempty"` // M9 外键约束（持久化）
}

// IndexMeta 二级索引元数据（T6；M10 支持 UNIQUE 唯一索引）。
type IndexMeta struct {
	ID     uint64   `json:"id"`
	Name   string   `json:"name"`
	Col    string   `json:"col"`
	Cols   []string `json:"cols,omitempty"` // 复合索引全列（空 = 单列索引 Col；仅登记，查询走扫描）
	Unique bool     `json:"unique,omitempty"` // M10：唯一索引（键值全表唯一）
}

// metaKey 表目录键。
var metaKey = []byte("m:tables")

// EncodeTableKey 行键：s{tableID:8B}{pk}
func EncodeTableKey(tableID uint64, pk []byte) []byte {
	key := make([]byte, 0, 1+8+len(pk))
	key = append(key, 's')
	key = binary.BigEndian.AppendUint64(key, tableID)
	key = append(key, pk...)
	return key
}

// EncodeIndexKey2 二级索引键：i{tableID:8B}{indexID:8B}{idxVal}p{pk}
// idxVal 采用排序友好编码（INT 翻转符号位），保证字节序 = 值语义序；
// 'p' 分隔符用于定位 pk 后缀；前缀 'i' < 's'，索引键整体位于行键区间之前，互不干扰。
func EncodeIndexKey2(tableID, indexID uint64, idxVal, pk []byte) []byte {
	key := make([]byte, 0, 1+8+8+len(idxVal)+1+len(pk))
	key = append(key, 'i')
	key = binary.BigEndian.AppendUint64(key, tableID)
	key = binary.BigEndian.AppendUint64(key, indexID)
	key = append(key, idxVal...)
	key = append(key, 'p')
	key = append(key, pk...)
	return key
}

// EncodeIndexKeyHead 索引键区间边界：i{tableID}{indexID}，**不含** 'p' 分隔符。
// 用于"该索引所有键"的扫描下界 / 上界（如整表索引清理、无值下界的范围查询）。
// v2.2.0 W12 修复：历史实现直接用 EncodeIndexKey2(tid, idxID, nil, nil) 作下界，
// 其尾部携带 0x70('p')，导致索引值首字节小于 'p' 的键（'a'..'o' 开头的 TEXT/VARCHAR
// 值，以及翻转符号位后首字节 < 0x70 的编码值）比较时小于下界而被整段漏扫——
// 表现为 DROP TABLE/DROP INDEX 后索引键残留、复用 tableID 的新表读到幽灵索引项
// 误报 duplicate unique key。
func EncodeIndexKeyHead(tableID, indexID uint64) []byte {
	key := make([]byte, 0, 1+8+8)
	key = append(key, 'i')
	key = binary.BigEndian.AppendUint64(key, tableID)
	key = binary.BigEndian.AppendUint64(key, indexID)
	return key
}

// indexPKSuffixLen 从索引键 i{tid}{idxID}{idxVal}p{pk} 提取主键后缀。
// idxValLen 为索引列编码后的定长字节数（INT/DECIMAL 恒 8B）：>=0 时 pk 位于固定偏移
// key[1+8+8+idxValLen+1:]，避免 LastIndexByte 定位受 pk/idxVal 内 0x70('p') 字节干扰
// （如 INT 主键低字节 0x70 → id≡112 mod 256 时旧解析会提取空 pk 导致索引扫描漏行）。
// idxValLen<0（变长索引值）时回退最后一个 'p' 定位（已知限制：变长 pk 末字节 0x70 仍歧义）。
func indexPKSuffixLen(key []byte, idxValLen int) []byte {
	if idxValLen >= 0 {
		off := 1 + 8 + 8 + idxValLen + 1
		if off <= len(key) {
			return key[off:]
		}
	}
	i := bytes.LastIndexByte(key, 'p')
	return key[i+1:]
}

// indexPKSuffix 变长索引值场景的旧入口（最后一个 'p' 定位）。
func indexPKSuffix(key []byte) []byte {
	return indexPKSuffixLen(key, -1)
}

// idxValLenOf 索引列编码后的定长字节数：INT/DECIMAL 恒 8B（idxBytes 翻转符号位），
// 其余类型（TEXT/DATE/BLOB）变长返回 -1，解码走 LastIndexByte 兜底。
func idxValLenOf(meta *TableMeta, idx *IndexMeta) int {
	ci := colIndex(meta, idx.Col)
	if ci >= 0 {
		switch meta.Columns[ci].Type {
		case "INT", "DECIMAL":
			return 8
		}
	}
	return -1
}

// IndexRange 索引扫描范围：[i{tableID}{indexID}{lo}, 上界)
// lo 为索引值字节（nil = 无下界，从该索引首个键开始）；
// hi 非 nil 时上界排他（idxVal < hi）；hi 为 nil 时上界为整表索引边界（+inf）。
// 等值匹配请用 EncodeIndexKey2 构造 [prefix(V), prefix(V)+0xff]。
func IndexRange(tableID, indexID uint64, lo, hi []byte) (start, end []byte) {
	// v2.2.0 W12：无值下界必须用不带 'p' 的键头，否则 idxVal 首字节 < 0x70 的键漏扫。
	if lo == nil {
		start = EncodeIndexKeyHead(tableID, indexID)
	} else {
		start = EncodeIndexKey2(tableID, indexID, lo, nil)
	}
	if hi == nil {
		end = EncodeIndexKeyHead(tableID+1, 0)
	} else {
		end = EncodeIndexKey2(tableID, indexID, hi, nil)
	}
	return start, end
}

// IndexTableRange 整表索引区间：[i{tableID}, i{tableID+1})
func IndexTableRange(tableID uint64) (start, end []byte) {
	// v2.2.0 W12：边界不带 'p'，保证该表全部索引键（任意首字节）都落在区间内。
	start = EncodeIndexKeyHead(tableID, 0)
	end = EncodeIndexKeyHead(tableID+1, 0)
	return start, end
}

// idxBytes 索引列值 → 排序友好字节（INT/DECIMAL 翻转符号位定长 8B；BLOB 解码 hex 原字节；DATE/TEXT 原字节）。
func idxBytes(v Value) ([]byte, error) {
	switch v.Kind {
	case "INT":
		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, uint64(v.I)^(1<<63))
		return b, nil
	case "DECIMAL":
		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, uint64(v.I)^(1<<63))
		return b, nil
	case "BLOB":
		return decodeHex(v.S)
	default:
		return []byte(v.S), nil
	}
}

// TableRange 表数据扫描范围：[s{tableID}, s{tableID+1})
func TableRange(tableID uint64) (start, end []byte) {
	start = EncodeTableKey(tableID, nil)
	end = EncodeTableKey(tableID+1, nil)
	return start, end
}

// pkBytes 主键列值 → 行键后缀字节。
// INT：定长 Big Endian（既有行为）；DECIMAL：翻转符号位 8 字节（与索引键一致）；
// DATE/TEXT：原字节；BLOB：解码后的原始字节（主键列为 BLOB 时，TEXT 字面量按 hex 解码）。
func pkBytes(t *TableMeta, v Value) ([]byte, error) {
	// 主键列为 BLOB：无论输入 Kind 是 TEXT（WHERE 字面量）还是 BLOB，一律 hex 解码。
	if t != nil && t.PK != "" {
		for _, c := range t.Columns {
			if c.Name == t.PK && c.Type == "BLOB" {
				return decodeHex(strings.ToUpper(v.S))
			}
		}
	}
	switch v.Kind {
	case "INT":
		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, uint64(v.I))
		return b, nil
	case "DECIMAL":
		b := make([]byte, 8)
		binary.BigEndian.PutUint64(b, uint64(v.I)^(1<<63))
		return b, nil
	case "BLOB":
		return decodeHex(v.S)
	default:
		return []byte(v.S), nil
	}
}

// pkBytesMulti 复合主键字节编码：按 PKCols 顺序逐列编码后拼接。
// 单列主键（PKCols 为空）时退化为 pkBytes 原行为；多列时 INT/DECIMAL 定长 8B，
// TEXT/DATE/BLOB 加 2B 长度前缀避免拼接歧义（如 "a"+"bc" 与 "ab"+"c"）。
func pkBytesMulti(t *TableMeta, vals []Value) ([]byte, error) {
	if len(t.PKCols) == 0 {
		for i, c := range t.Columns {
			if c.Name == t.PK {
				return pkBytes(t, vals[i])
			}
		}
		return nil, &SQLError{Msg: "table has no primary key: " + t.Name}
	}
	var buf []byte
	for _, pkCol := range t.PKCols {
		idx := -1
		for i, c := range t.Columns {
			if c.Name == pkCol {
				idx = i
				break
			}
		}
		if idx < 0 {
			return nil, &SQLError{Msg: "pk column not found: " + pkCol}
		}
		v := vals[idx]
		var b []byte
		switch v.Kind {
		case "INT":
			b = make([]byte, 8)
			binary.BigEndian.PutUint64(b, uint64(v.I))
		case "DECIMAL":
			b = make([]byte, 8)
			binary.BigEndian.PutUint64(b, uint64(v.I)^(1<<63))
		case "BLOB":
			raw, err := decodeHex(strings.ToUpper(v.S))
			if err != nil {
				return nil, err
			}
			b = raw
		default:
			b = []byte(v.S)
		}
		if v.Kind != "INT" && v.Kind != "DECIMAL" {
			lb := make([]byte, 2)
			binary.BigEndian.PutUint16(lb, uint16(len(b)))
			buf = append(buf, lb...)
		}
		buf = append(buf, b...)
	}
	return buf, nil
}

// pkPrefixBytes 主键前缀字节编码：按 PKCols 顺序对给定的前缀列值逐列编码拼接，
// 编码与 pkBytesMulti 完全一致（INT/DECIMAL 定长 8B，其余 2B 长度前缀），
// 保证"主键列等值前缀 = 行键字节前缀"，可据此构造有序 Seek 范围。
// 单列主键（PKCols 空）时退化为 pkBytes。
func pkPrefixBytes(t *TableMeta, vals []Value) ([]byte, error) {
	if len(t.PKCols) == 0 {
		if len(vals) == 0 {
			return nil, &SQLError{Msg: "no primary key value"}
		}
		return pkBytes(t, vals[0])
	}
	if len(vals) > len(t.PKCols) {
		vals = vals[:len(t.PKCols)]
	}
	var buf []byte
	for _, v := range vals {
		var b []byte
		switch v.Kind {
		case "INT":
			b = make([]byte, 8)
			binary.BigEndian.PutUint64(b, uint64(v.I))
		case "DECIMAL":
			b = make([]byte, 8)
			binary.BigEndian.PutUint64(b, uint64(v.I)^(1<<63))
		case "BLOB":
			raw, err := decodeHex(strings.ToUpper(v.S))
			if err != nil {
				return nil, err
			}
			b = raw
		default:
			b = []byte(v.S)
		}
		if v.Kind != "INT" && v.Kind != "DECIMAL" {
			lb := make([]byte, 2)
			binary.BigEndian.PutUint16(lb, uint16(len(b)))
			buf = append(buf, lb...)
		}
		buf = append(buf, b...)
	}
	return buf, nil
}

// indexColValue 计算索引键值：单列走 idxBytes；复合索引（Cols 非空）按多列拼接编码。
func indexColValue(t *TableMeta, idx *IndexMeta, row []Value) ([]byte, error) {
	if len(idx.Cols) > 0 {
		return multiIndexBytes(t, row, idx.Cols)
	}
	ci := colIndex(t, idx.Col)
	return idxBytes(row[ci])
}

// multiIndexBytes 复合索引键值：按 cols 顺序逐列编码后拼接。
// 与 pkBytesMulti 同一编码策略（INT/DECIMAL 定长 8B，其余 2B 长度前缀），
// 保证复合索引键无拼接歧义、唯一性检查按完整键前缀扫描。
func multiIndexBytes(t *TableMeta, row []Value, cols []string) ([]byte, error) {
	var buf []byte
	for _, col := range cols {
		ci := -1
		for i, c := range t.Columns {
			if c.Name == col {
				ci = i
				break
			}
		}
		if ci < 0 {
			return nil, &SQLError{Msg: "index column not found: " + col}
		}
		v := row[ci]
		var b []byte
		switch v.Kind {
		case "INT":
			b = make([]byte, 8)
			binary.BigEndian.PutUint64(b, uint64(v.I))
		case "DECIMAL":
			b = make([]byte, 8)
			binary.BigEndian.PutUint64(b, uint64(v.I)^(1<<63))
		case "BLOB":
			raw, err := decodeHex(strings.ToUpper(v.S))
			if err != nil {
				return nil, err
			}
			b = raw
		default:
			b = []byte(v.S)
		}
		if v.Kind != "INT" && v.Kind != "DECIMAL" {
			lb := make([]byte, 2)
			binary.BigEndian.PutUint16(lb, uint16(len(b)))
			buf = append(buf, lb...)
		}
		buf = append(buf, b...)
	}
	return buf, nil
}

// encodeRow 行值 → JSON 字节（按列定义序）。
// INT 存 number（兼容既有数据）；TEXT/DATE/DECIMAL/BLOB 存规范化字符串
// （DECIMAL 存按列 scale 的规范化字符串，v1.12.0 高精度，BLOB 存大写 hex）。
func encodeRow(t *TableMeta, vals []Value) ([]byte, error) {
	arr := make([]interface{}, len(vals))
	for i, v := range vals {
		if v.Kind == "NULL" {
			arr[i] = nil
		} else if v.Kind == "INT" {
			arr[i] = v.I
		} else {
			arr[i] = v.String()
		}
	}
	return json.Marshal(arr)
}

// decodeRowValue 还原 JSON 元素为第 i 列的 Value（类型强制，按列定义）。
func decodeRowValue(t *TableMeta, a interface{}, i int) (Value, error) {
	if a == nil {
		return Value{Kind: "NULL"}, nil
	}
	switch t.Columns[i].Type {
	case "INT":
		f, ok := a.(float64)
		if !ok {
			return Value{}, &SQLError{Msg: "corrupted row: int column"}
		}
		return IntVal(int64(f)), nil
	case "DECIMAL":
		s, ok := a.(string)
		if !ok {
			return Value{}, &SQLError{Msg: "corrupted row: decimal column"}
		}
		// v1.12.0 高精度：按列声明小数位还原（旧数据无 Scale → 默认 4，兼容）。
		scale := t.Columns[i].Scale
		if scale <= 0 || scale > maxDecScale {
			scale = decScale
		}
		scaled, canon, err := parseDecimalScaled(s, scale)
		if err != nil {
			return Value{}, &SQLError{Msg: "corrupted row: decimal column"}
		}
		return Value{Kind: "DECIMAL", I: scaled, S: canon, DS: scale}, nil
	case "DATE":
		s, ok := a.(string)
		if !ok {
			return Value{}, &SQLError{Msg: "corrupted row: date column"}
		}
		return Value{Kind: "DATE", S: s}, nil
	case "BLOB":
		s, ok := a.(string)
		if !ok {
			return Value{}, &SQLError{Msg: "corrupted row: blob column"}
		}
		return Value{Kind: "BLOB", S: s}, nil
	default: // TEXT
		s, ok := a.(string)
		if !ok {
			return Value{}, &SQLError{Msg: "corrupted row: text column"}
		}
		return StrVal(s), nil
	}
}

// decodeRow JSON 字节 → 行值（按列定义序，类型强制还原）。
func decodeRow(t *TableMeta, raw []byte) ([]Value, error) {
	var arr []interface{}
	if err := json.Unmarshal(raw, &arr); err != nil {
		return nil, err
	}
	if len(arr) != len(t.Columns) {
		return nil, &SQLError{Msg: "corrupted row"}
	}
	vals := make([]Value, len(arr))
	for i, a := range arr {
		v, err := decodeRowValue(t, a, i)
		if err != nil {
			return nil, err
		}
		vals[i] = v
	}
	return vals, nil
}

// decodeRowSelected JSON 字节 → 行值，仅还原 idxs 指定列（结果与 idxs 对齐）。
// W3 列投影下推：跳过未投影列的类型还原（含高精度 DECIMAL 解析等重操作），
// 未选列即使编码损坏也不会触发解析错误——语义上不会被访问。
func decodeRowSelected(t *TableMeta, raw []byte, idxs []int) ([]Value, error) {
	var arr []interface{}
	if err := json.Unmarshal(raw, &arr); err != nil {
		return nil, err
	}
	if len(arr) != len(t.Columns) {
		return nil, &SQLError{Msg: "corrupted row"}
	}
	vals := make([]Value, len(idxs))
	for j, i := range idxs {
		v, err := decodeRowValue(t, arr[i], i)
		if err != nil {
			return nil, err
		}
		vals[j] = v
	}
	return vals, nil
}

// rowValue 取某列的值。
func rowValue(t *TableMeta, row []Value, col string) (Value, error) {
	for i, c := range t.Columns {
		if c.Name == col {
			return row[i], nil
		}
	}
	return Value{}, &SQLError{Msg: "unknown column: " + col}
}

// loadTables 读取表目录（无目录时返回空）。
func loadTables(get func(key []byte) ([]byte, error)) ([]*TableMeta, error) {
	raw, err := get(metaKey)
	if err != nil {
		if err == storage.ErrNotFound {
			return nil, nil
		}
		return nil, err
	}
	if raw == nil || len(raw) == 0 {
		return nil, nil
	}
	var tabs []*TableMeta
	if err := json.Unmarshal(raw, &tabs); err != nil {
		return nil, &SQLError{Msg: "corrupted table catalog"}
	}
	return tabs, nil
}

// saveTables 序列化表目录。
func saveTables(tabs []*TableMeta) ([]byte, error) {
	return json.Marshal(tabs)
}

// findTable 按名查找。
func findTable(tabs []*TableMeta, name string) *TableMeta {
	for _, t := range tabs {
		if t.Name == name {
			return t
		}
	}
	return nil
}

// findTableInDB 按 (db, name) 精确查找表（v2.1.2 MDB-003/MDB-004）。
// db 为空按 default；TableMeta.DB 为空的存量表同样视为 default。
// 与 findTable 的区别：不做跨库同名回退，保证库级命名空间隔离。
func findTableInDB(tabs []*TableMeta, db, name string) *TableMeta {
	if db == "" {
		db = defaultDB
	}
	for _, t := range tabs {
		if t.Name != name {
			continue
		}
		if tableDB(t) == db {
			return t
		}
	}
	return nil
}

// nextTableID 分配新表 ID。
// v2.2.0 W12：目录内 max+1 在"删除 ID 最大的表"后会回落，使新表复用刚释放的 tableID，
// 与该表尚未清理干净的残留行键/索引键撞在同一物理键空间（残留索引键会让新表误报
// duplicate unique key）。这里保持旧签名兼容只读用途，实际分配请走 nextTableIDInTx，
// 由持久水位键保证单调不复用。
func nextTableID(tabs []*TableMeta) uint64 {
	var max uint64
	for _, t := range tabs {
		if t.ID > max {
			max = t.ID
		}
	}
	return max + 1
}

// tableSeqKey 已分配表 ID 的持久水位（单调递增，不随 DROP 回落）。
var tableSeqKey = []byte("m:tableseq")

// tableSeqStore 写水位所需的最小 KV 接口（*txn.Txn 及测试替身均满足）。
type tableSeqStore interface {
	Get(key []byte) ([]byte, error)
	Put(key, value []byte) error
}

// nextTableIDInTx 分配新表 ID 并写回水位：取 max(持久水位, 目录内 max)+1。
// 水位在调用方同一事务内落盘，因此 DROP TABLE/DATABASE 不会让 ID 回退复用。
func nextTableIDInTx(tx tableSeqStore, tabs []*TableMeta) (uint64, error) {
	var seq uint64
	raw, err := tx.Get(tableSeqKey)
	switch {
	case err == nil && len(raw) == 8:
		seq = binary.BigEndian.Uint64(raw)
	case err != nil && err != storage.ErrNotFound:
		return 0, err
	}
	id := nextTableID(tabs)
	if seq >= id {
		id = seq + 1
	}
	buf := make([]byte, 8)
	binary.BigEndian.PutUint64(buf, id)
	if err := tx.Put(tableSeqKey, buf); err != nil {
		return 0, err
	}
	return id, nil
}

// findIndex 按名查找表内索引。
func findIndex(t *TableMeta, name string) *IndexMeta {
	for i := range t.Indexes {
		if t.Indexes[i].Name == name {
			return &t.Indexes[i]
		}
	}
	return nil
}

// nextIndexID 分配表内新索引 ID。
func nextIndexID(t *TableMeta) uint64 {
	var max uint64
	for _, idx := range t.Indexes {
		if idx.ID > max {
			max = idx.ID
		}
	}
	return max + 1
}

// kvLess key 升序比较。
func kvLess(a, b []byte) bool { return bytes.Compare(a, b) < 0 }
