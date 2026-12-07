package sql

import (
	"encoding/csv"
	"io"
	"os"
	"strconv"
	"strings"
)

// P1 CSV 导入导出（详见 docs/T9_p1_csv_types.md）。
//
// 语法：
//   EXPORT TABLE t [(col, ...)] TO 'path'   — 导出表（或列子集）为 CSV
//   IMPORT INTO t FROM 'path'               — 从 CSV 导入建行（覆盖式增量）
//
// CSV 规范（RFC 4180 风格，P2-11 修订）：
//   - UTF-8 文本；首行为表头（列名，与表定义顺序一致）；后续每行为一条记录。
//   - 字段含逗号/双引号/换行时以双引号包裹，内部双引号翻倍（""）；换行随引号字段原样保留
//     （RFC 4180 多行字段，由 encoding/csv 保证）。
//   - NULL 编码为 \N（MySQL LOAD DATA 兼容）；TEXT 空串编码为空字段（与 NULL 明确区分）。
//   - 字面字符串 "\N" 导出为 "\\N"，导入时还原为 "\N"，避免与 NULL 标记二义。
//   - INT 为十进制整数；DATE 为 YYYY-MM-DD；DECIMAL 为十进制数（导出为规范化 4 位小数，
//     导入仅接受 ≤4 位小数，超精度报错——行协议数据保真，不做静默四舍五入；
//     SQL INSERT 路径仍按 MySQL 兼容四舍五入）；BLOB 为大写十六进制文本；TEXT 原样。
//
// 导入语义：主键重复的行跳过（不覆盖、不报错）；任一行的列数/类型非法则整体报错回滚（原子导入）。

// P2-11 行协议 NULL 标记：NULL 单元格 = \N（单个反斜杠 + N）；
// 字面字符串 "\N" 以 \\N（两个反斜杠 + N）转义，导入时还原。
const (
	nullToken      = "\\N"
	escapedNullTok = "\\\\N"
)

// execExport 导出表（或指定列）为 CSV 文件。
func (e *Executor) execExport(sess *Session, s *ExportStmt) (*Result, error) {
	tx, err := e.tm.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	tabs, err := loadTables(tx.Get)
	if err != nil {
		return nil, err
	}
	meta := findTable(tabs, s.Table)
	if meta == nil {
		return nil, &SQLError{Msg: "table not exists: " + s.Table}
	}
	cols := s.Columns
	if len(cols) == 0 {
		cols = make([]string, len(meta.Columns))
		for i, c := range meta.Columns {
			cols[i] = c.Name
		}
	} else {
		for _, c := range cols {
			if colIndex(meta, c) < 0 {
				return nil, &SQLError{Msg: "unknown column: " + c}
			}
		}
	}
	// v1.11.0 T32 增强：分块流式导出。行集不再全量驻留内存，按
	// exportChunkRanges 个物理区间为一块扫描、解码并立即写盘；CSV/JSON 逐块写，
	// Parquet 由流式 ParquetWriter 按行组阈值（65536 行）落盘 Row Group。
	// regionsOf 保证 ranges 按 StartKey 升序且键空间连续，分块顺序即全表内层键序
	// （与全量 scanMergedCluster 合并语义一致）。
	format := strings.ToUpper(s.Format)
	if format == "" {
		format = "CSV"
	}
	switch format {
	case "CSV", "JSON", "PARQUET":
	default:
		return nil, &SQLError{Msg: "unsupported export format: " + format}
	}
	f, err := os.Create(s.Path)
	if err != nil {
		return nil, &SQLError{Msg: "export failed: " + err.Error()}
	}
	defer f.Close()

	var cw *csv.Writer
	var pe *parquetExporter
	switch format {
	case "CSV":
		cw = csv.NewWriter(f)
		if err := cw.Write(cols); err != nil {
			return nil, &SQLError{Msg: "export failed: " + err.Error()}
		}
	case "PARQUET":
		pe, err = newParquetExporter(f, meta, cols)
		if err != nil {
			return nil, err
		}
	case "JSON":
		// exportJSON 分批调用（块粒度足够大，重建 bufio 开销可忽略；同一
		// 文件句柄顺序写安全）。
	}

	const exportChunkRanges = 64
	ranges := e.rowRanges(meta)
	var written int64
	for start := 0; start < len(ranges); start += exportChunkRanges {
		end := start + exportChunkRanges
		if end > len(ranges) {
			end = len(ranges)
		}
		pairs, err := e.scanMergedCluster(sess, tx, ranges[start:end])
		if err != nil {
			return nil, err
		}
		chunk := make([][]Value, 0, len(pairs))
		for _, kv := range pairs {
			row, err := decodeRow(meta, kv.Value)
			if err != nil {
				return nil, err
			}
			out := make([]Value, len(cols))
			for i, c := range cols {
				v, err := rowValue(meta, row, c)
				if err != nil {
					return nil, err
				}
				out[i] = v
			}
			chunk = append(chunk, out)
		}
		if len(chunk) == 0 {
			continue
		}
		switch format {
		case "CSV":
			for _, row := range chunk {
				rec := make([]string, len(row))
				for i, v := range row {
					rec[i] = csvValue(v)
				}
				if err := cw.Write(rec); err != nil {
					return nil, &SQLError{Msg: "export failed: " + err.Error()}
				}
			}
			cw.Flush()
			if err := cw.Error(); err != nil {
				return nil, &SQLError{Msg: "export failed: " + err.Error()}
			}
		case "JSON":
			if err := exportJSON(f, cols, chunk); err != nil {
				return nil, err
			}
		case "PARQUET":
			if err := pe.write(chunk); err != nil {
				return nil, err
			}
		}
		written += int64(len(chunk))
	}
	if format == "PARQUET" {
		if _, err := pe.close(); err != nil {
			return nil, err
		}
	}
	return &Result{Columns: cols, AffectedRows: int(written)}, nil
}

// csvValue 值 → CSV 字段文本（P2-11：NULL 编码为 \N；字面 "\N" 转义为 "\\N"；
// BLOB 按原始字节还原为文本，二进制载荷回落大写 hex；其余用规范化字符串）。
func csvValue(v Value) string {
	if v.Kind == "NULL" {
		return nullToken
	}
	if v.Kind == "TEXT" && v.S == nullToken {
		return escapedNullTok
	}
	if v.Kind == "BLOB" {
		// v2.3.0 W13-2：与协议层一致，导出的普通字符串列写原始文本；
		// 0A1B/FF00AA 这类二进制仍写大写 hex（导入时按 hex 还原，往返不变形）。
		return v.OutputText()
	}
	return v.String()
}

// execImport 从 CSV 文件导入建行（M9 增强：批量导入）。
//
// 默认（不指定 BATCH）：单事务原子导入——任何坏行（列数/类型非法）整体
// 回滚，主键重复行跳过（skipped 计数），保证"要么全部成功要么不落一行"。
// `BATCH n`：每成功 n 行提交一批（逐批提交策略，适合超大文件：内存中仅
// 保留一批的 ops，每批提交落 WAL，失败批次不影响已提交批次）。
// `IGNORE ERRORS`：宽松模式——坏行（列数/类型非法）计数跳过并继续，
// 不再整体回滚（主键重复始终只跳过计数）。
func (e *Executor) execImport(sess *Session, s *ImportStmt) (*Result, error) {
	// M14：mysqldump 兼容导入走独立实现（解析 CREATE TABLE/INSERT 灌入）
	if s.Format == "MYSQLDUMP" {
		return e.execImportDump(sess, s)
	}
	tx, err := e.tm.Begin()
	if err != nil {
		return nil, err
	}
	defer tx.Rollback()
	tabs, err := loadTables(tx.Get)
	if err != nil {
		return nil, err
	}
	meta := findTable(tabs, s.Table)
	if meta == nil {
		return nil, &SQLError{Msg: "table not exists: " + s.Table}
	}
	f, err := os.Open(s.Path)
	if err != nil {
		return nil, &SQLError{Msg: "import failed: " + err.Error()}
	}
	defer f.Close()
	r := csv.NewReader(f)
	r.FieldsPerRecord = -1
	header, err := r.Read()
	if err != nil {
		return nil, &SQLError{Msg: "import failed: empty or invalid csv: " + err.Error()}
	}
	if len(header) != len(meta.Columns) {
		return nil, &SQLError{Msg: "import failed: csv column count mismatch"}
	}
	for i, h := range header {
		if strings.TrimSpace(h) != meta.Columns[i].Name {
			return nil, &SQLError{Msg: "import failed: header mismatch at column " + strconv.Itoa(i+1) + ": " + h}
		}
	}
	inserted, skipped, bad, batches := 0, 0, 0, 0
	batchRows := 0 // v1.12.0：BATCH 按"数据行数"分批（此前按 kv 操作数，多索引宽表下批偏小）
	var ops []kvOp
	// seen 记录"本批（同事务）已收集但未 apply 的行主键"：避免 CSV 文件内
	// 重复主键在事务唯一性检查盲区（未提交写不可见）下被后行覆盖，保证
	// IMPORT 的 skipped 语义对文件内重复同样生效。
	seen := make(map[string]bool)
	// flush 提交当前批（exec2pcWrite 内部 Commit，落 WAL）；BATCH>0 时开启新事务续读。
	flush := func() error {
		if len(ops) == 0 {
			return nil
		}
		if err := e.exec2pcWrite(sess, tx, ops); err != nil {
			return err
		}
		ops = nil
		if s.Batch <= 0 {
			return nil
		}
		batches++
		batchRows = 0
		nt, err := e.tm.Begin()
		if err != nil {
			return err
		}
		ntabs, err := loadTables(nt.Get)
		if err != nil {
			_ = nt.Rollback()
			return err
		}
		nmeta := e.lookupTableInStmt(sess, nt, ntabs, s.Table)
		if nmeta == nil {
			_ = nt.Rollback()
			return &SQLError{Msg: "table not exists: " + s.Table}
		}
		tx, meta = nt, nmeta
		tabs = ntabs
		seen = make(map[string]bool)
		return nil
	}
	for {
		rec, err := r.Read()
		if err != nil {
			if err == io.EOF {
				break
			}
			return nil, &SQLError{Msg: "import failed: " + err.Error()}
		}
		if len(rec) != len(meta.Columns) {
			if s.IgnoreErrors {
				bad++
				continue
			}
			return nil, &SQLError{Msg: "import failed: row column count mismatch"}
		}
		vals := make([]Value, len(rec))
		badRow := false
		for i, cell := range rec {
			v, err := parseCell(meta.Columns[i].Type, cell, meta.Columns[i].Scale)
			if err != nil {
				if s.IgnoreErrors {
					badRow = true
					break
				}
				return nil, err
			}
			vals[i] = v
		}
		if badRow {
			bad++
			continue
		}
		// 文件内重复主键：跳过并计数（事务内已收集行对唯一性检查不可见，
		// 用 seen 集合保证"同一批内后行不覆盖前行"）
		bvals, err := e.buildRow(meta, nil, vals, nil)
		if err != nil {
			if s.IgnoreErrors {
				bad++
				continue
			}
			return nil, err
		}
		pk, err := e.pkOf(meta, bvals)
		if err != nil {
			if s.IgnoreErrors {
				bad++
				continue
			}
			return nil, err
		}
		if seen[string(pk)] {
			skipped++
			continue
		}
		seen[string(pk)] = true
		rops, ok, err := e.insertRowOps(sess, tx, tabs, meta, nil, vals, true)
		if err != nil {
			if s.IgnoreErrors {
				bad++
				continue
			}
			return nil, err
		}
		if ok {
			inserted++
			ops = append(ops, rops...)
			batchRows++
			if s.Batch > 0 && batchRows >= s.Batch {
				if err := flush(); err != nil {
					return nil, err
				}
			}
		} else {
			skipped++
		}
	}
	// 尾批提交；BATCH>0 时释放 flush 预开的空事务
	if err := flush(); err != nil {
		return nil, err
	}
	if s.Batch > 0 {
		_ = tx.Rollback()
	}
	return &Result{Columns: []string{"inserted", "skipped", "errors", "batches"}, AffectedRows: inserted, Rows: [][]Value{{IntVal(int64(inserted)), IntVal(int64(skipped)), IntVal(int64(bad)), IntVal(int64(batches))}}}, nil
}

// parseCell CSV 字段 → 列类型值（P2-11 修订；v1.12.0 按列声明 scale）。
// 所有类型统一识别 \N 为 NULL；TEXT 单元格 \\N 还原为字面 "\N"；
// DECIMAL 导入拒绝超过列声明 scale 的小数位（数据保真，不静默四舍五入；
// 未声明 scale 按默认 4 位，与旧版行为一致）。
func parseCell(typ, cell string, scale int) (Value, error) {
	if cell == nullToken {
		return Value{Kind: "NULL"}, nil
	}
	switch typ {
	case "INT":
		n, err := strconv.ParseInt(strings.TrimSpace(cell), 10, 64)
		if err != nil {
			return Value{}, &SQLError{Msg: "import failed: invalid INT: " + cell}
		}
		return IntVal(n), nil
	case "TEXT":
		if cell == escapedNullTok {
			return StrVal(nullToken), nil
		}
		return StrVal(cell), nil
	case "DATE":
		if err := validateDate(cell); err != nil {
			return Value{}, &SQLError{Msg: "import failed: invalid DATE: " + cell}
		}
		return Value{Kind: "DATE", S: cell}, nil
	case "DECIMAL":
		// v1.12.0 高精度：按列声明 scale 解析；超过列 scale 的小数位拒绝
		// （数据保真，不静默四舍五入；与 INSERT 的 coerceValueScaled 四舍五入
		// 策略区分：导入路径要求源数据精度完整还原）。
		trimmed := strings.TrimSpace(cell)
		if scale <= 0 || scale > maxDecScale {
			scale = decScale
		}
		if decimalFracDigits(trimmed) > scale {
			return Value{}, &SQLError{Msg: "import failed: DECIMAL exceeds " + strconv.Itoa(scale) + " decimal places: " + cell}
		}
		scaled, canon, err := parseDecimalScaled(trimmed, scale)
		if err != nil {
			return Value{}, &SQLError{Msg: "import failed: invalid DECIMAL: " + cell}
		}
		return Value{Kind: "DECIMAL", I: scaled, S: canon, DS: scale}, nil
	case "BLOB":
		// v2.3.0 W13-2：合法 hex 单元格按 hex 还原（旧导出文件/--hex-blob 兼容），
		// 其余按普通字符串的 UTF-8 字节导入，与 INSERT 'str' 口径一致。
		return blobValueFromText(cell), nil
	}
	return Value{}, &SQLError{Msg: "unsupported column type: " + typ}
}

// decimalFracDigits 返回十进制文本按定点展开后的实际小数位数（含科学计数法换算）。
// 例："123.45" -> 2、"123.4500" -> 4、"1.2E3" -> 0、"6.0E-4" -> 5、"1E+06" -> 0。
func decimalFracDigits(s string) int {
	i := 0
	n := len(s)
	if i < n && (s[i] == '+' || s[i] == '-') {
		i++
	}
	for i < n && isDigit(s[i]) {
		i++
	}
	frac := 0
	if i < n && s[i] == '.' {
		i++
		for i < n && isDigit(s[i]) {
			frac++
			i++
		}
	}
	exp := 0
	expNeg := false
	if i < n && (s[i] == 'e' || s[i] == 'E') {
		i++
		if i < n && (s[i] == '+' || s[i] == '-') {
			expNeg = s[i] == '-'
			i++
		}
		for i < n && isDigit(s[i]) {
			exp = exp*10 + int(s[i]-'0')
			i++
		}
		if expNeg {
			exp = -exp
		}
	}
	digits := frac - exp
	if digits < 0 {
		digits = 0
	}
	return digits
}
