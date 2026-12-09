package sql

import (
	"bytes"
	"strings"

	"github.com/zhengkuanhua/openxdb/pkg/sharding"
	"github.com/zhengkuanhua/openxdb/pkg/storage"
	"github.com/zhengkuanhua/openxdb/pkg/txn"
)

// fkChildScanPairs scans child-table rows that may reference the parent row.
//
// v2.5.0 W18-4: the FK linkage scan used to read local ranges only, so a node
// that does not own the child table's region (pure forward node, or a node
// whose regions were migrated away by auto balance) collected zero child rows
// and silently skipped ON DELETE CASCADE / ON UPDATE CASCADE / SET NULL work
// while the parent row delete itself still succeeded. Cluster-aware scan is
// used as soon as any child range is not locally owned; single-node and
// all-local deployments keep the exact previous code path.
func (e *Executor) fkChildScanPairs(sess *Session, tx txn.Txn, child *TableMeta) ([]storage.KVPair, error) {
	ranges := e.rowRanges(child)
	if sess == nil || !e.clusterEnabled() {
		return e.scanMerged(tx, ranges)
	}
	for _, r := range ranges {
		rid, _ := sharding.DecodeRegionKey(r.Start)
		if !e.regionLocal(rid) {
			return e.scanMergedCluster(sess, tx, ranges)
		}
	}
	return e.scanMerged(tx, ranges)
}

// fkRef 寮曠敤鍏崇郴锛堝瓙琛?+ 澶栭敭瀹氫箟锛夈€?
type fkRef struct {
	child *TableMeta
	fk    *ForeignKey
}

// fkParentDB 澶栭敭鐖惰〃褰掑睘搴擄紙v2.3.0 W14-2锛夛細RefDB 涓虹┖琛ㄧず涓庡瓙琛ㄥ悓搴?
// 锛堝瓨閲忓閿笌鏈檺瀹氬悕鐨勫閿潎鎸夋鍙ｅ緞锛夛紝闈炵┖涓烘樉寮忚法搴撻檺瀹氥€?
func fkParentDB(child *TableMeta, fk *ForeignKey) string {
	if fk.RefDB != "" {
		return fk.RefDB
	}
	if child == nil {
		return defaultDB
	}
	return tableDB(child)
}

// fkRefName 澶栭敭鐖惰〃鐨勫彲璇诲悕锛氳法搴撻檺瀹氾紙鎴栨樉寮忛檺瀹氾級鏃跺甫搴撳墠缂€锛?
// 鐢ㄤ簬閿欒淇℃伅涓?DDL 鍥炴樉銆?
func fkRefName(child *TableMeta, fk *ForeignKey) string {
	if fk.RefDB != "" {
		return fk.RefDB + "." + fk.RefTable
	}
	return fk.RefTable
}

// findFKParent 鎸夛紙鐖跺簱, 鐖惰〃鍚嶏級瑙ｆ瀽澶栭敭鐖惰〃銆傛湭闄愬畾搴撳悕鏃跺彧鍦ㄥ瓙琛ㄦ墍鍦?
// 搴撳唴鏌ユ壘锛屼笉鍐嶈法搴撳洖閫€鍒板叾瀹冨簱鐨勫悓鍚嶈〃锛圵14-2 娑堥櫎璇粦锛夈€?
func findFKParent(tabs []*TableMeta, child *TableMeta, fk *ForeignKey) *TableMeta {
	return findTableInDB(tabs, fkParentDB(child, fk), fk.RefTable)
}

// fkPointsTo 鍒ゆ柇澶栭敭 fk锛堝畾涔夊湪 child 涓婏級鏄惁浠?parent 涓虹埗琛ㄣ€?
func fkPointsTo(child *TableMeta, fk *ForeignKey, parent *TableMeta) bool {
	if parent == nil || fk.RefTable != parent.Name {
		return false
	}
	return fkParentDB(child, fk) == tableDB(parent)
}

// fkReferencing 鏀堕泦鎵€鏈変互 parent 涓虹埗琛ㄧ殑澶栭敭鍏崇郴锛堝惈璺ㄥ簱瀛愯〃锛涜嚜寮曠敤
// 澶栭敭涓庢棫琛屼负涓€鑷翠笉鍙備笌琛岀骇鑱斿姩锛夈€?
func fkReferencing(tabs []*TableMeta, parent *TableMeta) []fkRef {
	var refs []fkRef
	for _, t := range tabs {
		if t == parent {
			continue
		}
		for i := range t.ForeignKeys {
			if fkPointsTo(t, &t.ForeignKeys[i], parent) {
				refs = append(refs, fkRef{child: t, fk: &t.ForeignKeys[i]})
			}
		}
	}
	return refs
}

// unbindForeignKeysTo 瑙ｉ櫎鎵€鏈夎〃锛堝惈璺ㄥ簱琛級涓婁互 parent 涓虹埗琛ㄧ殑澶栭敭瀹氫箟锛?
// 杩斿洖鏄惁鏈夋敼鍔紙W14-2 璺ㄥ簱澶栭敭瑙ｇ粦锛夈€傛寜 (鐖跺簱, 鐖惰〃鍚? 绮剧‘鍖归厤锛?
// 涓嶄細璇激鍏跺畠搴撶殑鍚屽悕琛ㄥ閿€?
func unbindForeignKeysTo(tabs []*TableMeta, parent *TableMeta) bool {
	changed := false
	for _, t := range tabs {
		if t == nil || len(t.ForeignKeys) == 0 {
			continue
		}
		nfk := make([]ForeignKey, 0, len(t.ForeignKeys))
		for _, fk := range t.ForeignKeys {
			if fkPointsTo(t, &fk, parent) {
				changed = true
				continue
			}
			nfk = append(nfk, fk)
		}
		if len(nfk) != len(t.ForeignKeys) {
			t.ForeignKeys = nfk
		}
	}
	return changed
}

// validateForeignKeys 寤鸿〃鏃舵牎楠屽閿畾涔夛細鐖惰〃瀛樺湪銆佸垪瀛樺湪涓旀暟閲忎竴鑷淬€?
// 寮曠敤鍒椾负鐖惰〃涓婚敭銆佸垪绫诲瀷鍏煎锛堝瓙鍒楃被鍨嬮』涓庣埗寮曠敤鍒楃被鍨嬩竴鑷达級銆?
func validateForeignKeys(tabs []*TableMeta, meta *TableMeta) error {
	for i := range meta.ForeignKeys {
		fk := &meta.ForeignKeys[i]
		parent := findFKParent(tabs, meta, fk)
		if parent == nil {
			return &SQLError{Msg: "foreign key referenced table not exists: " + fkRefName(meta, fk)}
		}
		if len(fk.Columns) == 0 || len(fk.Columns) != len(fk.RefColumns) {
			return &SQLError{Msg: "foreign key column count mismatch"}
		}
		// 寮曠敤鍒楀繀椤讳负鐖惰〃涓婚敭锛圡9 鍙栬垗锛氫粎鏀寔寮曠敤涓婚敭锛?
		for _, rc := range fk.RefColumns {
			if rc != parent.PK {
				return &SQLError{Msg: "foreign key referenced column must be primary key: " + rc}
			}
		}
		for _, cc := range fk.Columns {
			if colIndex(meta, cc) < 0 {
				return &SQLError{Msg: "unknown column in foreign key: " + cc}
			}
		}
		// 绫诲瀷鍏煎锛氬瓙鍒楃被鍨嬩笌鐖朵富閿垪绫诲瀷涓€鑷?
		pkType := ""
		for _, c := range parent.Columns {
			if c.Name == parent.PK {
				pkType = c.Type
				break
			}
		}
		for _, cc := range fk.Columns {
			for _, c := range meta.Columns {
				if c.Name == cc && strings.ToUpper(c.Type) != pkType {
					return &SQLError{Msg: "foreign key column type mismatch: " + cc + " (" + c.Type + " vs " + pkType + ")"}
				}
			}
		}
		fk.OnDelete = strings.ToUpper(fk.OnDelete)
		if fk.OnDelete == "" {
			fk.OnDelete = "RESTRICT"
		}
		fk.OnUpdate = strings.ToUpper(fk.OnUpdate)
		if fk.OnUpdate == "" {
			fk.OnUpdate = "RESTRICT"
		}
		// P0-3锛歋ET NULL 瑕佹眰澶栭敭鍒楀彲绌衡€斺€斿閿垪涓嶅緱涓轰富閿垪
		// 锛堜富閿殣鍚?NOT NULL锛岀疆 NULL 浼氱牬鍧忚閿紝寤鸿〃鏃剁洿鎺ユ嫆缁濓級銆?
		if fk.OnDelete == "SET NULL" || fk.OnUpdate == "SET NULL" {
			for _, cc := range fk.Columns {
				if pkHasCol(meta, cc) {
					return &SQLError{Msg: "foreign key SET NULL requires nullable column: " + cc}
				}
			}
		}
	}
	return nil
}

// pkHasCol 鍒ゆ柇鍒楁槸鍚﹀睘浜庤〃涓婚敭锛堝崟鍒?PK 鎴栧鍚?PKCols 鐨勪竴閮ㄥ垎锛夈€?
func pkHasCol(meta *TableMeta, col string) bool {
	if meta.PK != "" && meta.PK == col {
		return true
	}
	for _, c := range meta.PKCols {
		if c == col {
			return true
		}
	}
	return false
}

// fkRowMatches 鍒ゆ柇瀛愯鏄惁寮曠敤鐖惰锛堟寜澶栭敭鍒楀€奸€愬姣旇緝锛夈€?
func fkRowMatches(parent *TableMeta, parentRow []Value, child *TableMeta, childRow []Value, fk *ForeignKey) bool {
	for i, rc := range fk.RefColumns {
		pv, err := rowValue(parent, parentRow, rc)
		if err != nil {
			return false
		}
		cv, err := rowValue(child, childRow, fk.Columns[i])
		if err != nil {
			return false
		}
		if compareVal(pv, cv) != 0 {
			return false
		}
	}
	return true
}

// checkFKOnRow 瀛愯〃鎻掑叆/鏇存柊鍓嶆鏌ュ叏閮ㄥ閿紩鐢ㄥ瓨鍦ㄦ€э紙鐖惰〃琛屽繀椤诲瓨鍦ㄤ笖鍖归厤锛夈€?
func (e *Executor) checkFKOnRow(sess *Session, tx txn.Txn, tabs []*TableMeta, meta *TableMeta, vals []Value) error {
	for i := range meta.ForeignKeys {
		fk := &meta.ForeignKeys[i]
		parent := findFKParent(tabs, meta, fk)
		if parent == nil {
			return &SQLError{Msg: "foreign key referenced table not exists: " + fkRefName(meta, fk)}
		}
		if !e.fkParentRowExists(sess, tx, parent, meta, vals, fk) {
			return &SQLError{Msg: "foreign key constraint violated: no matching row in " + fkRefName(meta, fk) + " for column(s) " + strings.Join(fk.Columns, ",")}
		}
	}
	return nil
}

// fkParentRowExists 璇诲彇鐖惰〃涓婚敭琛屽苟鍋氬畬鏁村尮閰嶃€?
func (e *Executor) fkParentRowExists(sess *Session, tx txn.Txn, parent *TableMeta, child *TableMeta, childRow []Value, fk *ForeignKey) bool {
	// 瀛愯〃澶栭敭鍒楀€?
	subVals := make([]Value, len(fk.Columns))
	for j, c := range fk.Columns {
		v, err := rowValue(child, childRow, c)
		if err != nil {
			return false
		}
		subVals[j] = v
	}
	pk, err := pkBytes(parent, subVals[0])
	if err != nil {
		return false
	}
	rid, err := e.locateRow(parent, pk)
	if err != nil {
		return false
	}
	raw, err := e.getKVCluster(sess, tx, e.rowKeyAt(parent, rid, pk))
	if err != nil {
		if err == storage.ErrNotFound {
			return false
		}
		return false
	}
	parentRow, err := decodeRow(parent, raw)
	if err != nil {
		return false
	}
	return fkRowMatches(parent, parentRow, child, childRow, fk)
}

// collectFKDeleteOps 鍒犻櫎鐖惰〃琛屾椂鐨勫閿仈鍔細鎵弿寮曠敤鐖惰〃鐨勫叏閮ㄥ瓙琛ㄨ锛?
// 鍖归厤寮曠敤琛岀殑鎸?ON DELETE 澶勭悊鈥斺€擟ASCADE 鏀堕泦瀛愯鍒犻櫎 ops锛堝惈绱㈠紩娓呯悊锛夛紱
// SET NULL 鏀堕泦瀛愯澶栭敭鍒楃疆 NULL ops锛堢储寮曢敭鍒犻櫎 + 琛岄噸鍐欙紝鍘熷瓙鍚屼簨鍔★級锛?
// RESTRICT锛堥粯璁わ級鐩存帴鎶ラ敊闃绘鍒犻櫎銆?
func (e *Executor) collectFKDeleteOps(sess *Session, tx txn.Txn, tabs []*TableMeta, parent *TableMeta, parentRow []Value) ([]kvOp, error) {
	var ops []kvOp
	for _, ref := range fkReferencing(tabs, parent) {
		pairs, err := e.fkChildScanPairs(sess, tx, ref.child)
		if err != nil {
			return nil, err
		}
		for _, kv := range pairs {
			row, err := decodeRow(ref.child, kv.Value)
			if err != nil {
				return nil, err
			}
			if !fkRowMatches(parent, parentRow, ref.child, row, ref.fk) {
				continue
			}
			if ref.fk.OnDelete == "CASCADE" {
				rid := ridOf(kv.Key)
				pk := pkSuffixOf(ref.child, innerOf(kv.Key))
				dops, err := e.delIndexKeyOps(ref.child, row, pk, rid)
				if err != nil {
					return nil, err
				}
				ops = append(ops, dops...)
				ops = append(ops, kvOp{Key: kv.Key, Delete: true})
				continue
			}
			if ref.fk.OnDelete == "SET NULL" {
				newRow := append([]Value{}, row...)
				for _, c := range ref.fk.Columns {
					ci := colIndex(ref.child, c)
					newRow[ci] = Value{Kind: "NULL"}
				}
				rid := ridOf(kv.Key)
				pk := pkSuffixOf(ref.child, innerOf(kv.Key))
				dops, err := e.delIndexKeyOps(ref.child, row, pk, rid)
				if err != nil {
					return nil, err
				}
				ops = append(ops, dops...)
				raw, err := encodeRow(ref.child, newRow)
				if err != nil {
					return nil, err
				}
				ops = append(ops, kvOp{Key: kv.Key, Value: raw})
				iops, err := e.putIndexKeyOps(sess, tx, ref.child, newRow, pk, rid, nil, nil)
				if err != nil {
					return nil, err
				}
				ops = append(ops, iops...)
				continue
			}
			return nil, &SQLError{Msg: "foreign key constraint violated: " + ref.child.Name + " references " + parent.Name}
		}
	}
	return ops, nil
}

// collectFKUpdateOps 鏇存柊鐖惰〃琛屼笖涓婚敭鍊煎彉鍖栨椂鐨勫閿仈鍔細鎵弿寮曠敤鐖惰〃鐨勫叏閮?
// 瀛愯〃琛岋紝鍖归厤鏃х埗閿€肩殑鎸?ON UPDATE 鍔ㄤ綔澶勭悊锛?
//   - RESTRICT锛堥粯璁わ級锛氬瓨鍦ㄥ紩鐢ㄨ鍒欐姤閿欓樆姝㈡洿鏂帮紙涓?ON DELETE RESTRICT 鍚岃涔夛級锛?
//   - CASCADE锛氭敹闆嗗瓙琛屾洿鏂?ops锛堝閿垪鏀逛负鏂扮埗閿搴斿€硷紝鍚棫绱㈠紩閿垹闄ゃ€?
//     琛岄噸鍐欍€佹柊绱㈠紩閿啓鍏ワ級锛涜嫢绾ц仈鏀瑰啓瀛愯鑷韩涓婚敭锛岄€掑綊鑱斿姩鏇存繁灞傚紩鐢紱
//   - SET NULL锛氭敹闆嗗瓙琛屽閿垪缃?NULL 鐨?ops锛堝閿垪涓嶅彲绌哄湪寤鸿〃鏍￠獙宸叉嫆缁濓級銆?
//
// 鎵€鏈?ops 涓庣埗琛屾洿鏂板悓浜嬪姟鍘熷瓙鎻愪氦锛?PC锛夛紝璺?region 鍚屾牱鐢熸晥銆?
func (e *Executor) collectFKUpdateOps(sess *Session, tx txn.Txn, tabs []*TableMeta, parent *TableMeta, parentRow, newParentRow []Value) ([]kvOp, error) {
	return e.collectFKUpdateOpsRec(sess, tx, tabs, parent, parentRow, newParentRow, make(map[string]bool))
}

func (e *Executor) collectFKUpdateOpsRec(sess *Session, tx txn.Txn, tabs []*TableMeta, parent *TableMeta, parentRow, newParentRow []Value, visited map[string]bool) ([]kvOp, error) {
	var ops []kvOp
	for _, ref := range fkReferencing(tabs, parent) {
		pairs, err := e.fkChildScanPairs(sess, tx, ref.child)
		if err != nil {
			return nil, err
		}
		for _, kv := range pairs {
			row, err := decodeRow(ref.child, kv.Value)
			if err != nil {
				return nil, err
			}
			if !fkRowMatches(parent, parentRow, ref.child, row, ref.fk) {
				continue
			}
			rid := ridOf(kv.Key)
			cpk := pkSuffixOf(ref.child, innerOf(kv.Key))
			switch ref.fk.OnUpdate {
			case "CASCADE":
				newRow := append([]Value{}, row...)
				for i, rc := range ref.fk.RefColumns {
					nv, err := rowValue(parent, newParentRow, rc)
					if err != nil {
						return nil, err
					}
					ci := colIndex(ref.child, ref.fk.Columns[i])
					newRow[ci] = nv
				}
				// 瀛愯涓婚敭琚骇鑱旀敼鍐?鈫?閫掑綊鑱斿姩鏇存繁灞傚紩鐢紙澶氱骇澶栭敭閾撅級
				ncpk, err := e.pkOf(ref.child, newRow)
				if err != nil {
					return nil, err
				}
				if !bytes.Equal(cpk, ncpk) {
					mark := ref.child.Name + ":" + string(cpk)
					if !visited[mark] {
						visited[mark] = true
						sub, err := e.collectFKUpdateOpsRec(sess, tx, tabs, ref.child, row, newRow, visited)
						if err != nil {
							return nil, err
						}
						ops = append(ops, sub...)
					}
				}
				dops, err := e.delIndexKeyOps(ref.child, row, cpk, rid)
				if err != nil {
					return nil, err
				}
				ops = append(ops, dops...)
				raw, err := encodeRow(ref.child, newRow)
				if err != nil {
					return nil, err
				}
				if bytes.Equal(cpk, ncpk) {
					// 涓婚敭鏈彉锛氬師鍦板啓琛?
					ops = append(ops, kvOp{Key: kv.Key, Value: raw})
				} else {
					// 涓婚敭琚骇鑱旀敼鍐欙細鍒犳棫琛岄敭銆佹寜鏂颁富閿矾鐢卞啓鏂拌閿紙琛屼笌绱㈠紩鍚?region锛?
					ops = append(ops, kvOp{Key: kv.Key, Delete: true})
					nrid, err := e.locateRow(ref.child, ncpk)
					if err != nil {
						return nil, err
					}
					ops = append(ops, kvOp{Key: e.rowKeyAt(ref.child, nrid, ncpk), Value: raw})
					rid = nrid
				}
				iops, err := e.putIndexKeyOps(sess, tx, ref.child, newRow, cpk, rid, nil, nil)
				if err != nil {
					return nil, err
				}
				ops = append(ops, iops...)
			case "SET NULL":
				// 澶栭敭鍒椾笉鍙┖锛堝惈涓轰富閿級宸插湪寤鸿〃鏍￠獙鎷掔粷锛屾澶勯槻寰℃€у啀鏌?
				for _, c := range ref.fk.Columns {
					if pkHasCol(ref.child, c) {
						return nil, &SQLError{Msg: "foreign key SET NULL requires nullable column: " + c}
					}
				}
				newRow := append([]Value{}, row...)
				for _, c := range ref.fk.Columns {
					ci := colIndex(ref.child, c)
					newRow[ci] = Value{Kind: "NULL"}
				}
				dops, err := e.delIndexKeyOps(ref.child, row, cpk, rid)
				if err != nil {
					return nil, err
				}
				ops = append(ops, dops...)
				raw, err := encodeRow(ref.child, newRow)
				if err != nil {
					return nil, err
				}
				ops = append(ops, kvOp{Key: kv.Key, Value: raw})
				iops, err := e.putIndexKeyOps(sess, tx, ref.child, newRow, cpk, rid, nil, nil)
				if err != nil {
					return nil, err
				}
				ops = append(ops, iops...)
			default: // RESTRICT锛堝惈缂虹渷锛?
				return nil, &SQLError{Msg: "foreign key constraint violated: " + ref.child.Name + " references " + parent.Name}
			}
		}
	}
	return ops, nil
}
