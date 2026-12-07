package sql_test

import (
	"fmt"
	"strings"
	"testing"
)

// TestW173JsonWildcardWrite 覆盖 v2.4.0 W17-3：JSON_SET 通配 / 递归下降路径写入。
// W15-3 时期通配路径只读（写入报 `wildcard path is read-only`），本项解除该限制：
// 展开为具体路径后按「命中即替换」落地，命中集合为空时文档原样返回。
func TestW173JsonWildcardWrite(t *testing.T) {
	e := newEngine(t)

	// `.*` 通配对象全部成员：逐个替换为新值。
	jsonWantText(t, e, "SELECT JSON_SET('{\"a\": 1, \"b\": 2}', '$.*', 9)", "{\"a\": 9, \"b\": 9}")
	// `[*]` 通配数组全部元素。
	jsonWantText(t, e, "SELECT JSON_SET('[1, 2, 3]', '$[*]', 0)", "[0, 0, 0]")
	// 通配 + 后续成员：数组元素投影写入。
	jsonWantText(t, e,
		"SELECT JSON_SET('{\"items\": [{\"id\": 1, \"n\": \"a\"}, {\"id\": 2, \"n\": \"b\"}]}', '$.items[*].id', 7)",
		"{\"items\": [{\"id\": 7, \"n\": \"a\"}, {\"id\": 7, \"n\": \"b\"}]}")
	// 通配 + 后续下标。
	jsonWantText(t, e,
		"SELECT JSON_SET('{\"rows\": [[1, 2], [3, 4]]}', '$.rows[*][0]', 0)",
		"{\"rows\": [[0, 2], [0, 4]]}")
	// 递归下降 `..` 与 `**` 等价：所有同名成员一并替换。
	jsonWantText(t, e,
		"SELECT JSON_SET('{\"a\": {\"x\": 1}, \"b\": {\"x\": 2}}', '$..x', 5)",
		"{\"a\": {\"x\": 5}, \"b\": {\"x\": 5}}")
	jsonWantText(t, e,
		"SELECT JSON_SET('{\"a\": [{\"x\": 1}, [{\"x\": 2}]]}', '$**.x', 5)",
		"{\"a\": [{\"x\": 5}, [{\"x\": 5}]]}")
	// 写入值为 JSON 文档时按结构写入每个命中位置。
	jsonWantText(t, e,
		"SELECT JSON_SET('{\"a\": 1, \"b\": 2}', '$.*', JSON_ARRAY(1))",
		"{\"a\": [1], \"b\": [1]}")
	// 命中集合为空：文档原样返回，不报错。
	jsonWantText(t, e, "SELECT JSON_SET('{}', '$.*', 1)", "{}")
	jsonWantText(t, e, "SELECT JSON_SET('[]', '$[*]', 1)", "[]")
	jsonWantText(t, e, "SELECT JSON_SET('{\"a\": 1}', '$..zzz', 1)", "{\"a\": 1}")
	// 通配与具体路径混用：按实参顺序依次生效。
	jsonWantText(t, e, "SELECT JSON_SET('{\"a\": 1, \"b\": 2}', '$.*', 9, '$.a', 3)", "{\"a\": 3, \"b\": 9}")
	// 通配替换既有的 `[-1]` 具体路径口径不回归。
	jsonWantText(t, e, "SELECT JSON_SET('[1, 2, 3]', '$[-1]', 9)", "[1, 2, 9]")
}

// TestW173JsonWildcardWriteErrors 覆盖 W17-3 的拒绝口径。
func TestW173JsonWildcardWriteErrors(t *testing.T) {
	e := newEngine(t)

	// 通配命中文档根等价整体替换，拒绝写入（否则其余路径会指向失效位置）。
	mustErr(t, e, "SELECT JSON_SET('{\"a\": 1}', '$**', 2)", "wildcard path matches the document root")
	mustErr(t, e, "SELECT JSON_SET('[1, 2]', '$[*]', 2, '$**', 3)", "wildcard path matches the document root")
	// 展开结果超过预算上限：直接报错，避免组合爆炸。
	var b strings.Builder
	b.WriteString("[")
	for i := 0; i < 4200; i++ {
		if i > 0 {
			b.WriteString(", ")
		}
		fmt.Fprintf(&b, "%d", i)
	}
	b.WriteString("]")
	mustErr(t, e, fmt.Sprintf("SELECT JSON_SET('%s', '$[*]', 0)", b.String()),
		"wildcard path matches too many elements")
}
