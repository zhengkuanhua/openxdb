package cluster

// v2.1.4 W6：远端排序窗口键解析回归测试。
//
// 背景（TC-DML-022 暴露的真实缺陷）：orderlimit.go 构造 SortSpec 时未携带
// DECIMAL 列的 Scale，远端 decSortScaled 以 scale=0 解析 "12000.00" 直接
// 报错；旧 sortRowLess 在比较函数内吞错返回 false，排序退化为物理键序，
// 远端窗口按物理序取前 N 行下发，coordinator 再排序截断 → ORDER BY 数值列
// + LIMIT/OFFSET 在跨节点场景返回错误结果且完全静默。
//
// 覆盖点：
//  1. DECIMAL 按 Scale 定点排序（不退化、窗口行正确）；
//  2. INT 升降序；
//  3. NULL 键 MySQL 语义（升序最前 / 降序最后）；
//  4. 排序键解析失败必须显式报错（fail-fast，禁止静默错序）；
//  5. 稳定排序：等键保持物理序。

import (
	"testing"
)

// qrow 快捷构造远端行（Value 为列 JSON 数组字节）。
func qrow(v string) QueryRow {
	return QueryRow{Key: []byte("k"), Value: []byte(v)}
}

func rowValues(rows []QueryRow) []string {
	out := make([]string, len(rows))
	for i, r := range rows {
		out[i] = string(r.Value)
	}
	return out
}

func wantRowValues(t *testing.T, name string, got []QueryRow, want ...string) {
	t.Helper()
	g := rowValues(got)
	if len(g) != len(want) {
		t.Fatalf("%s: want %d rows, got %d (%v)", name, len(want), len(g), g)
	}
	for i := range want {
		if g[i] != want[i] {
			t.Fatalf("%s: row %d want %s, got %s (all=%v)", name, i, want[i], g[i], g)
		}
	}
}

// TestV214W6SortDecimalScale DECIMAL 按 Scale 定点排序：修复前该场景整段退化。
func TestV214W6SortDecimalScale(t *testing.T) {
	rows := []QueryRow{
		qrow(`["alice","9000.00"]`),
		qrow(`["bob","6000.00"]`),
		qrow(`["carol","12000.00"]`),
		qrow(`["zoe","0.00"]`),
	}
	spec := &SortSpec{ColIndex: 1, Kind: "DECIMAL", Scale: 2, Desc: true}
	got, err := sortRowsBySpec(rows, spec)
	if err != nil {
		t.Fatalf("sortRowsBySpec: %v", err)
	}
	wantRowValues(t, "DECIMAL desc", got,
		`["carol","12000.00"]`, `["alice","9000.00"]`, `["bob","6000.00"]`, `["zoe","0.00"]`)

	// 窗口截取语义（远端仅下发 top-N）：LIMIT 2 应取 carol/alice。
	got2 := got
	if len(got2) > 2 {
		got2 = got2[:2]
	}
	wantRowValues(t, "DECIMAL desc limit2", got2, `["carol","12000.00"]`, `["alice","9000.00"]`)
}

// TestV214W6SortDecimalMissingScale 未携带 Scale 时必须报错，不得静默退化为物理序。
func TestV214W6SortDecimalMissingScale(t *testing.T) {
	rows := []QueryRow{
		qrow(`["a","1.50"]`),
		qrow(`["b","2.50"]`),
	}
	spec := &SortSpec{ColIndex: 1, Kind: "DECIMAL", Desc: true} // Scale 缺省 = 0
	if _, err := sortRowsBySpec(rows, spec); err == nil {
		t.Fatalf("want error for DECIMAL scale=0 with fractional values, got nil")
	}
}

// TestV214W6SortIntDesc INT 升/降序。
func TestV214W6SortIntDesc(t *testing.T) {
	rows := []QueryRow{
		qrow(`[3,"c"]`),
		qrow(`[1,"a"]`),
		qrow(`[2,"b"]`),
	}
	got, err := sortRowsBySpec(rows, &SortSpec{ColIndex: 0, Kind: "INT"})
	if err != nil {
		t.Fatalf("asc: %v", err)
	}
	wantRowValues(t, "INT asc", got, `[1,"a"]`, `[2,"b"]`, `[3,"c"]`)

	got, err = sortRowsBySpec(rows, &SortSpec{ColIndex: 0, Kind: "INT", Desc: true})
	if err != nil {
		t.Fatalf("desc: %v", err)
	}
	wantRowValues(t, "INT desc", got, `[3,"c"]`, `[2,"b"]`, `[1,"a"]`)
}

// TestV214W6SortNullPlacement NULL 键：升序最前、降序最后。
func TestV214W6SortNullPlacement(t *testing.T) {
	rows := []QueryRow{
		qrow(`[2,"b"]`),
		qrow(`[null,"a"]`),
		qrow(`[1,"c"]`),
	}
	got, err := sortRowsBySpec(rows, &SortSpec{ColIndex: 0, Kind: "INT"})
	if err != nil {
		t.Fatalf("asc: %v", err)
	}
	wantRowValues(t, "NULL asc", got, `[null,"a"]`, `[1,"c"]`, `[2,"b"]`)

	got, err = sortRowsBySpec(rows, &SortSpec{ColIndex: 0, Kind: "INT", Desc: true})
	if err != nil {
		t.Fatalf("desc: %v", err)
	}
	wantRowValues(t, "NULL desc", got, `[2,"b"]`, `[1,"c"]`, `[null,"a"]`)
}

// TestV214W6SortStableOnEqualKeys 等键稳定：保持物理序（不因排序抖动改变分页）。
func TestV214W6SortStableOnEqualKeys(t *testing.T) {
	rows := []QueryRow{
		qrow(`["r1",5]`),
		qrow(`["r2",5]`),
		qrow(`["r3",5]`),
	}
	got, err := sortRowsBySpec(rows, &SortSpec{ColIndex: 1, Kind: "INT", Desc: true})
	if err != nil {
		t.Fatalf("stable: %v", err)
	}
	wantRowValues(t, "stable", got, `["r1",5]`, `["r2",5]`, `["r3",5]`)
}

// TestV214W6SortKeyTypeMismatch 排序键类型失配必须报错（旧版静默转空串排到最前）。
func TestV214W6SortKeyTypeMismatch(t *testing.T) {
	rows := []QueryRow{
		qrow(`["a","x"]`),
		qrow(`["b","y"]`),
	}
	if _, err := sortRowsBySpec(rows, &SortSpec{ColIndex: 0, Kind: "TEXT"}); err != nil {
		// 第 1 列是字符串，正常；此处仅确保不因失配误报。
		t.Fatalf("unexpected error for TEXT sort: %v", err)
	}
	rows2 := []QueryRow{
		qrow(`[1,"x"]`),
		qrow(`[2,"y"]`),
	}
	if _, err := sortRowsBySpec(rows2, &SortSpec{ColIndex: 0, Kind: "TEXT"}); err == nil {
		t.Fatalf("want error for TEXT sort on numeric column, got nil")
	}
	if _, err := sortRowsBySpec(rows2, &SortSpec{ColIndex: 5, Kind: "INT"}); err == nil {
		t.Fatalf("want error for out-of-range col index, got nil")
	}
}
