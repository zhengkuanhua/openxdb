package sql_test

import "testing"

// TestW153JsonPathWildcard 覆盖 v2.3.0 W15-3：JSON 路径通配与递归下降
// （`.*` / `[*]` / `**` / `..` / `[-n]` / `[last]`）。
func TestW153JsonPathWildcard(t *testing.T) {
	e := newEngine(t)

	// `.*` 通配对象全部成员值（按文档顺序），结果按数组回传。
	jsonWantText(t, e, "SELECT JSON_EXTRACT('{\"a\": 1, \"b\": 2}', '$.*')", "[1, 2]")
	// `[*]` 通配数组全部元素。
	jsonWantText(t, e, "SELECT JSON_EXTRACT('[1, 2, 3]', '$[*]')", "[1, 2, 3]")
	// 通配 + 后续成员：数组元素投影。
	jsonWantText(t, e, "SELECT JSON_EXTRACT('{\"items\": [{\"id\": 1}, {\"id\": 2}]}', '$.items[*].id')", "[1, 2]")
	// 通配 + 后续下标。
	jsonWantText(t, e, "SELECT JSON_EXTRACT('{\"rows\": [[1, 2], [3, 4]]}', '$.rows[*][0]')", "[1, 3]")

	// `[-1]` 与 `[last]` 自尾部计数。
	jsonWantText(t, e, "SELECT JSON_EXTRACT('[1, 2, 3]', '$[-1]')", "3")
	jsonWantText(t, e, "SELECT JSON_EXTRACT('[1, 2, 3]', '$[-2]')", "2")
	jsonWantText(t, e, "SELECT JSON_EXTRACT('[1, 2, 3]', '$[last]')", "3")

	// `..` 与 `**` 递归下降等价。
	jsonWantText(t, e, "SELECT JSON_EXTRACT('{\"a\": {\"x\": 1}, \"b\": {\"x\": 2}}', '$..x')", "[1, 2]")
	jsonWantText(t, e, "SELECT JSON_EXTRACT('{\"a\": {\"x\": 1}, \"b\": {\"x\": 2}}', '$**.x')", "[1, 2]")
	// 递归下降跨越数组层级。
	jsonWantText(t, e, "SELECT JSON_EXTRACT('{\"a\": [{\"x\": 1}, [{\"x\": 2}]]}', '$..x')", "[1, 2]")

	// 通配/递归无命中返回 NULL；单选路径仍返回标量而非数组。
	for _, stmt := range []string{
		"SELECT JSON_EXTRACT('{\"a\": 1}', '$..zzz')",
		"SELECT JSON_EXTRACT('[1, 2]', '$[9]')",
	} {
		if rows := mustRows(t, e, stmt); rows[0][0].Kind != "NULL" {
			t.Fatalf("%s 期望 NULL，实际 %+v", stmt, rows[0][0])
		}
	}
	jsonWantText(t, e, "SELECT JSON_EXTRACT('{\"a\": 1}', '$.a')", "1")

	// JSON_LENGTH 走通配路径：命中集合长度（JSON_LENGTH 返回 INT）。
	if rows := mustRows(t, e, "SELECT JSON_LENGTH('{\"a\": 1, \"b\": 2}', '$.*')"); rows[0][0].I != 2 {
		t.Fatalf("JSON_LENGTH 通配路径期望 2，实际 %+v", rows[0][0])
	}
}

// TestW153JsonPathWildcardSetAndErrors 覆盖 W15-3 的写入口径与语法报错。
func TestW153JsonPathWildcardSetAndErrors(t *testing.T) {
	e := newEngine(t)

	// 通配/递归路径自 v2.4.0 W17-3 起可写入（命中集合逐个替换，详见 json_wildcard_write_v240_test.go）。
	jsonWantText(t, e, "SELECT JSON_SET('{\"a\": 1}', '$.*', 2)", "{\"a\": 2}")
	jsonWantText(t, e, "SELECT JSON_SET('{\"a\": 1}', '$..a', 2)", "{\"a\": 2}")
	// `[-1]` 可写入尾部元素。
	jsonWantText(t, e, "SELECT JSON_SET('[1, 2, 3]', '$[-1]', 9)", "[1, 2, 9]")
	// 自尾部越界按数组下标越界报错。
	mustErr(t, e, "SELECT JSON_SET('[1, 2]', '$[-9]', 9)", "out of range")

	// 非法下标与残缺语法仍报错。
	mustErr(t, e, "SELECT JSON_EXTRACT('[1, 2]', '$[x]')", "invalid array index")
	mustErr(t, e, "SELECT JSON_EXTRACT('[1, 2]', '$[-0]')", "invalid array index")
	mustErr(t, e, "SELECT JSON_EXTRACT('[1, 2]', '$[0')", "missing ']'")
}
