// Copyright (c) 2024-2026 OpenXDB Contributors
//
// This program is free software: you can redistribute it and/or modify
// it under the terms of the GNU Affero General Public License as published
// by the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// This program is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
// GNU Affero General Public License for more details.
//
// You should have received a copy of the GNU Affero General Public License
// along with this program.  If not, see <https://www.gnu.org/licenses/>.
//
// AIGC 合规声明：本文件由 AI 辅助生成并经人工审阅，内容为 v2.1.4 W4 内置标量
// 函数族（TC-FUN-101~112）的注册、分派与求值实现。

package sql

import (
	"math"
	"strconv"
	"strings"
	"unicode/utf8"
)

// v2.1.4 W4：MySQL 通用标量函数族（字符串 / 数值 / 空值 / 类型转换）。
//
// 背景：v1.19.0 D6 引入 Expr.Fn 函数调用节点后，只有 JSON 函数族
// （json_func.go）登记于此路径；其余内置函数在解析层直接报
// "function %q not supported"，导致 ORM / 报表 SQL 中常见的
// CONCAT / UPPER / LENGTH / SUBSTR / ROUND / IFNULL 等全部不可用
// （KNOWN_LIMITATIONS §4 TC-FUN-101~109、111）。
//
// 设计取舍：
//   - 复用既有 Expr.Fn 节点与求值路径（evalExprForRow / evalSetExpr），
//     不新增 AST 结构，也不改执行热点签名；求值入口统一为 evalFuncCall：
//     先本组标量函数，未命中回退 jsonFuncValue（JSON 语义不变）；
//   - 纯数据函数（不依赖会话/时钟）全部为确定性函数，可安全参与 M9
//     查询缓存；依赖会话或时钟的 NOW / CURDATE / CONNECTION_ID 走
//     session_func.go 的无参路径，见 isVolatileNoArgFunc 的缓存准入说明；
//   - 返回值沿用既有 Value Kind（INT / DECIMAL / TEXT / NULL），不引入
//     新类型；NULL 入参按 SQL 语义传播（CONCAT / IFNULL / COALESCE /
//     NULLIF 按 MySQL 各自语义处理，见各函数注释）；
//   - 数值函数统一在 DECIMAL 缩放域运算（roundScaled / decValScaled），
//     与 v1.12.0 高精度 DECIMAL 口径一致，避免浮点误差扩散；
//   - 与 MySQL 的边界差异（TRIM 单参、无 COLLATE / 字符集转换、CAST
//     目标类型收敛到内核五类型）记入 KNOWN_LIMITATIONS §4。

// scalarFuncNameSet 已登记的带参标量函数名集合（大小写不敏感）。
// 注意：NOW / CURDATE / CURRENT_DATE / CONNECTION_ID 属无参函数，
// 由 parser 走 parseScalarFuncColumn 路径，不在此表（见 session_func.go）。
var scalarFuncNameSet = map[string]bool{
	// 字符串函数（TC-FUN-101~106）
	"CONCAT":    true,
	"UPPER":     true,
	"UCASE":     true,
	"LOWER":     true,
	"LCASE":     true,
	"LENGTH":    true,
	"OCTET_LENGTH": true,
	"CHAR_LENGTH":  true,
	"CHARACTER_LENGTH": true,
	"SUBSTR":    true,
	"SUBSTRING": true,
	"TRIM":      true,
	"LTRIM":     true,
	"RTRIM":     true,
	"REPLACE":   true,
	// 数值函数（TC-FUN-107~108）
	"ROUND":   true,
	"CEIL":    true,
	"CEILING": true,
	"FLOOR":   true,
	"ABS":     true,
	"MOD":     true,
	"POWER":   true,
	"POW":     true,
	// 空值函数（TC-FUN-109）
	"IFNULL":   true,
	"COALESCE": true,
	"NULLIF":   true,
	// 类型转换（TC-FUN-111）
	"CAST": true,
}

// isScalarFuncName 判定函数名是否为本组已登记标量函数（大小写不敏感）。
func isScalarFuncName(name string) bool {
	return scalarFuncNameSet[strings.ToUpper(name)]
}

// evalFuncCall 函数调用节点统一求值入口（v2.1.4 W4）。
// 先按通用标量函数求值；未登记时回退 jsonFuncValue，保证 v1.19.0 D6
// 的 JSON 函数语义与报错文本完全不变。两族函数名无交集（见两处 name set），
// 因此分派顺序不产生歧义。
func evalFuncCall(fn string, args []Value, argIsJSON []bool) (Value, error) {
	if v, ok, err := scalarFuncValue(fn, args); ok || err != nil {
		return v, err
	}
	// v2.3.0 W15-1：用户定义函数（CREATE FUNCTION 登记在 m:procedures）在
	// 表达式中的调用，见 user_func.go。内建函数优先，未命中内建才回落目录。
	if v, ok, err := evalUserFuncValue(fn, args); ok || err != nil {
		return v, err
	}
	if isJSONFuncName(strings.ToUpper(fn)) {
		return jsonFuncValue(fn, args, argIsJSON)
	}
	// 既非内建标量/JSON 函数、也不在函数目录：保持 v2.1.4 W4 之前的报错文本。
	return Value{}, errf("function %q not supported", fn)
}

// scalarFuncValue 求值非 JSON 标量函数。
// handled=false 表示函数名不属于本组（由调用方回退 JSON 分派）；
// 属于本组但实参非法时返回 handled=true 与明确错误，不静默吞掉。
func scalarFuncValue(fn string, args []Value) (v Value, handled bool, err error) {
	upper := strings.ToUpper(fn)
	if !isScalarFuncName(upper) {
		return Value{}, false, nil
	}
	v, err = evalScalarFuncCall(upper, args)
	return v, true, err
}

// evalScalarFuncCall 按函数名分派到具体实现。name 已转大写。
func evalScalarFuncCall(name string, args []Value) (Value, error) {
	switch name {
	case "CONCAT":
		return concatFunc(args)
	case "UPPER", "UCASE":
		return caseFunc(name, args, strings.ToUpper)
	case "LOWER", "LCASE":
		return caseFunc(name, args, strings.ToLower)
	case "LENGTH", "OCTET_LENGTH":
		return lengthFunc(name, args)
	case "CHAR_LENGTH", "CHARACTER_LENGTH":
		return charLengthFunc(name, args)
	case "SUBSTR", "SUBSTRING":
		return substrFunc(args)
	case "TRIM":
		return trimFunc(name, args, " ")
	case "LTRIM":
		return trimFunc(name, args, " ")
	case "RTRIM":
		return trimFunc(name, args, " ")
	case "REPLACE":
		return replaceFunc(args)
	case "ROUND":
		return roundFunc(args)
	case "CEIL", "CEILING":
		return ceilFloorFunc(args, true)
	case "FLOOR":
		return ceilFloorFunc(args, false)
	case "ABS":
		return absFunc(args)
	case "MOD":
		return modFunc(args)
	case "POWER", "POW":
		return powerFunc(args)
	case "IFNULL":
		return ifnullFunc(args)
	case "COALESCE":
		return coalesceFunc(args)
	case "NULLIF":
		return nullifFunc(args)
	case "CAST":
		return castFunc(args)
	}
	// 不可达：isScalarFuncName 与 switch 分支保持一一对应。
	return Value{}, errf("function %q not supported", name)
}

// scalarIsNull 判断值是否为 SQL NULL。
func scalarIsNull(v Value) bool { return v.Kind == "NULL" }

// nullValue 构造 SQL NULL 值（与 jsonNullValue 同源语义）。
func nullValue() Value { return Value{Kind: "NULL"} }

// scalarText 取函数实参的文本形态（MySQL 隐式转字符串口径）：
// INT / DECIMAL / DATE / BLOB 按规范文本，NULL 由调用方先行处理。
func scalarText(v Value) string { return jsonTextOf(v) }

// scalarNum 把实参折算到 DECIMAL 缩放域，返回 (缩放值, 小数位)。
// isInt 表示原始值为 INT（用于 ABS / MOD 等需保持整数形态的函数）。
// TEXT 实参按 MySQL 隐式转换尝试解析数字，解析失败给出明确错误，不静默取 0
// （边界见 KNOWN_LIMITATIONS §4）。
func scalarNum(fn string, v Value) (scaled int64, ds int, isInt bool, err error) {
	switch v.Kind {
	case "INT":
		return v.I, 0, true, nil
	case "DECIMAL":
		return v.I, decDS(v), false, nil
	case "TEXT", "DATE", "BLOB":
		s := strings.TrimSpace(scalarText(v))
		f, perr := strconv.ParseFloat(s, 64)
		if perr != nil {
			return 0, 0, false, errf("argument to %s is not numeric: %q", fn, s)
		}
		return int64(math.Round(f * float64(pow10Int64(decScale)))), decScale, false, nil
	}
	return 0, 0, false, errf("argument to %s is not numeric", fn)
}

// concatFunc CONCAT(str1, str2, ...)：MySQL 语义为任一实参为 NULL 则整体
// 返回 NULL（与 CONCAT_WS 跳过 NULL 的行为不同）；实参至少 1 个，全部按
// 文本拼接，返回 TEXT。
func concatFunc(args []Value) (Value, error) {
	if err := jsonArgCount("CONCAT", args, 1, -1); err != nil {
		return Value{}, err
	}
	var b strings.Builder
	for _, a := range args {
		if scalarIsNull(a) {
			return nullValue(), nil
		}
		b.WriteString(scalarText(a))
	}
	return StrVal(b.String()), nil
}

// caseFunc UPPER / LOWER 系列：单实参转大写/小写，NULL 传播。
func caseFunc(fn string, args []Value, conv func(string) string) (Value, error) {
	if err := jsonArgCount(fn, args, 1, 1); err != nil {
		return Value{}, err
	}
	if scalarIsNull(args[0]) {
		return nullValue(), nil
	}
	return StrVal(conv(scalarText(args[0]))), nil
}

// lengthFunc LENGTH / OCTET_LENGTH：返回字节长度（MySQL：LENGTH 按字节计，
// 与 CHAR_LENGTH 的字符数不同）。中文每字 3 字节，测试覆盖该口径。
func lengthFunc(fn string, args []Value) (Value, error) {
	if err := jsonArgCount(fn, args, 1, 1); err != nil {
		return Value{}, err
	}
	if scalarIsNull(args[0]) {
		return nullValue(), nil
	}
	return IntVal(int64(len(scalarText(args[0])))), nil
}

// charLengthFunc CHAR_LENGTH / CHARACTER_LENGTH：返回字符数（UTF-8 rune）。
func charLengthFunc(fn string, args []Value) (Value, error) {
	if err := jsonArgCount(fn, args, 1, 1); err != nil {
		return Value{}, err
	}
	if scalarIsNull(args[0]) {
		return nullValue(), nil
	}
	return IntVal(int64(utf8.RuneCountInString(scalarText(args[0])))), nil
}

// substrFunc SUBSTR / SUBSTRING(str, pos[, len])：pos 为 1-based，
// 负数表示自尾部倒数，pos = 0 返回空串；len 省略表示取到结尾，负 len
// 返回空串（与 MySQL 一致）。按 rune 切分，避免截断多字节字符。
func substrFunc(args []Value) (Value, error) {
	fn := "SUBSTR"
	if err := jsonArgCount(fn, args, 2, 3); err != nil {
		return Value{}, err
	}
	if scalarIsNull(args[0]) || scalarIsNull(args[1]) {
		return nullValue(), nil
	}
	if len(args) == 3 && scalarIsNull(args[2]) {
		return nullValue(), nil
	}
	runes := []rune(scalarText(args[0]))
	n := len(runes)
	pos, _, _, err := scalarNum(fn, args[1])
	if err != nil {
		return Value{}, err
	}
	// 位置实参按整数位取值（MySQL 对 1.5 视为 1.5 的截断口径，取整数部分）。
	if args[1].Kind == "DECIMAL" {
		pos = pos / pow10Int64(decDS(args[1]))
	}
	if pos == 0 {
		return StrVal(""), nil
	}
	// length < 0 表示"取到结尾"（三参形式才赋值）。
	var length int64 = -1
	if len(args) == 3 {
		length, _, _, err = scalarNum(fn, args[2])
		if err != nil {
			return Value{}, err
		}
		if args[2].Kind == "DECIMAL" {
			length = length / pow10Int64(decDS(args[2]))
		}
	}
	start := int(pos)
	if start < 0 {
		start = n + start + 1
	}
	if start < 1 {
		// 起点落到首字符之前：裁掉负区间后再分配长度（MySQL 行为）。
		if length >= 0 {
			length += int64(start - 1)
		}
		start = 1
	}
	if start > n {
		return StrVal(""), nil
	}
	end := n
	if length >= 0 {
		if length <= 0 {
			return StrVal(""), nil
		}
		end = start - 1 + int(length)
		if end > n {
			end = n
		}
	}
	return StrVal(string(runes[start-1 : end])), nil
}

// trimFunc TRIM / LTRIM / RTRIM：单实参，去除首尾（或单侧）半角空格。
// 多字符/指定字符集的 TRIM(BOTH 'x' FROM s) 语法暂不支持，见
// KNOWN_LIMITATIONS §4。
func trimFunc(fn string, args []Value, cut string) (Value, error) {
	if err := jsonArgCount(fn, args, 1, 1); err != nil {
		return Value{}, err
	}
	if scalarIsNull(args[0]) {
		return nullValue(), nil
	}
	s := scalarText(args[0])
	switch fn {
	case "LTRIM":
		return StrVal(strings.TrimLeft(s, cut)), nil
	case "RTRIM":
		return StrVal(strings.TrimRight(s, cut)), nil
	}
	return StrVal(strings.Trim(s, cut)), nil
}

// replaceFunc REPLACE(str, from, to)：区分大小写全量替换；
// from 为空串时原样返回 str（MySQL 行为），任一实参 NULL 返回 NULL。
func replaceFunc(args []Value) (Value, error) {
	if err := jsonArgCount("REPLACE", args, 3, 3); err != nil {
		return Value{}, err
	}
	for _, a := range args {
		if scalarIsNull(a) {
			return nullValue(), nil
		}
	}
	src := scalarText(args[0])
	from := scalarText(args[1])
	if from == "" {
		return StrVal(src), nil
	}
	return StrVal(strings.ReplaceAll(src, from, scalarText(args[2]))), nil
}

// roundFunc ROUND(x[, d])：d >= 0 时按小数位四舍五入（d = 0 或省略返回
// INT）；d < 0 时向整数高位取整（ROUND(1234, -2) = 1200）。
func roundFunc(args []Value) (Value, error) {
	fn := "ROUND"
	if err := jsonArgCount(fn, args, 1, 2); err != nil {
		return Value{}, err
	}
	if scalarIsNull(args[0]) {
		return nullValue(), nil
	}
	if len(args) == 2 && scalarIsNull(args[1]) {
		return nullValue(), nil
	}
	scaled, ds, _, err := scalarNum(fn, args[0])
	if err != nil {
		return Value{}, err
	}
	d := int64(0)
	if len(args) == 2 {
		dsArg, dsArgScale, _, nerr := scalarNum(fn, args[1])
		if nerr != nil {
			return Value{}, nerr
		}
		if dsArgScale > 0 {
			dsArg = dsArg / pow10Int64(dsArgScale)
		}
		d = dsArg
	}
	if d >= 0 {
		if d > int64(maxDecScale) {
			d = int64(maxDecScale)
		}
		to := int(d)
		r := roundScaled(scaled, ds, to)
		if to == 0 {
			return IntVal(r), nil
		}
		return decValScaled(r, to), nil
	}
	if -d > 18 {
		return IntVal(0), nil
	}
	unit := pow10Int64(int(-d))
	q := scaled / unit
	r := scaled % unit
	half := unit / 2
	if r >= half {
		q++
	} else if r <= -half {
		q--
	}
	return IntVal(q * unit), nil
}

// ceilFloorFunc CEIL / CEILING（up=true）与 FLOOR：返回 INT。
func ceilFloorFunc(args []Value, up bool) (Value, error) {
	fn := "CEIL"
	if !up {
		fn = "FLOOR"
	}
	if err := jsonArgCount(fn, args, 1, 1); err != nil {
		return Value{}, err
	}
	if scalarIsNull(args[0]) {
		return nullValue(), nil
	}
	scaled, ds, _, err := scalarNum(fn, args[0])
	if err != nil {
		return Value{}, err
	}
	if ds <= 0 {
		return IntVal(scaled), nil
	}
	unit := pow10Int64(ds)
	q := scaled / unit
	r := scaled % unit
	if up && r > 0 {
		q++
	} else if !up && r < 0 {
		q--
	}
	return IntVal(q), nil
}

// absFunc ABS(x)：保持入参形态（INT 返回 INT，DECIMAL 保留小数位）。
func absFunc(args []Value) (Value, error) {
	if err := jsonArgCount("ABS", args, 1, 1); err != nil {
		return Value{}, err
	}
	if scalarIsNull(args[0]) {
		return nullValue(), nil
	}
	if args[0].Kind == "INT" {
		if args[0].I == math.MinInt64 {
			return Value{}, errf("ABS out of range")
		}
		if args[0].I < 0 {
			return IntVal(-args[0].I), nil
		}
		return IntVal(args[0].I), nil
	}
	scaled, ds, _, err := scalarNum("ABS", args[0])
	if err != nil {
		return Value{}, err
	}
	if scaled == math.MinInt64 {
		return Value{}, errf("ABS out of range")
	}
	if scaled < 0 {
		scaled = -scaled
	}
	return decValScaled(scaled, ds), nil
}

// modFunc MOD(n, m)：余数符号随被除数（MySQL 语义）；除数为 0 返回 NULL。
func modFunc(args []Value) (Value, error) {
	fn := "MOD"
	if err := jsonArgCount(fn, args, 2, 2); err != nil {
		return Value{}, err
	}
	for _, a := range args {
		if scalarIsNull(a) {
			return nullValue(), nil
		}
	}
	aScaled, aDS, aIsInt, err := scalarNum(fn, args[0])
	if err != nil {
		return Value{}, err
	}
	bScaled, bDS, bIsInt, err := scalarNum(fn, args[1])
	if err != nil {
		return Value{}, err
	}
	scale := aDS
	if bDS > scale {
		scale = bDS
	}
	a := roundScaled(aScaled, aDS, scale)
	b := roundScaled(bScaled, bDS, scale)
	if b == 0 {
		return nullValue(), nil
	}
	r := a % b
	if aIsInt && bIsInt {
		return IntVal(r), nil
	}
	return decValScaled(r, scale), nil
}

// powerFunc POWER / POW(x, y)：按 DECIMAL（默认 4 位小数）返回；
// 结果非有限值或超出 int64 缩放范围时返回 NULL（MySQL 对溢出返回 NULL/double
// 的差异见 KNOWN_LIMITATIONS §4）。
func powerFunc(args []Value) (Value, error) {
	fn := "POWER"
	if err := jsonArgCount(fn, args, 2, 2); err != nil {
		return Value{}, err
	}
	for _, a := range args {
		if scalarIsNull(a) {
			return nullValue(), nil
		}
	}
	aScaled, aDS, _, err := scalarNum(fn, args[0])
	if err != nil {
		return Value{}, err
	}
	bScaled, bDS, _, err := scalarNum(fn, args[1])
	if err != nil {
		return Value{}, err
	}
	base := float64(aScaled) / float64(pow10Int64(aDS))
	exp := float64(bScaled) / float64(pow10Int64(bDS))
	res := math.Pow(base, exp)
	if math.IsNaN(res) || math.IsInf(res, 0) {
		return nullValue(), nil
	}
	// 整数结果按 INT 返回（与 MySQL 客户端把 double 1024 显示为 "1024" 的
	// 观感一致）；非整数结果落 DECIMAL 4 位，沿用内核默认小数位口径。
	if res == math.Trunc(res) && math.Abs(res) < 1e18 {
		return IntVal(int64(res)), nil
	}
	scaledF := math.Round(res * float64(pow10Int64(decScale)))
	if scaledF > math.MaxInt64 || scaledF < math.MinInt64 {
		return nullValue(), nil
	}
	return decValScaled(int64(scaledF), decScale), nil
}

// ifnullFunc IFNULL(expr, alt)：expr 为 NULL 返回 alt，否则返回 expr。
func ifnullFunc(args []Value) (Value, error) {
	if err := jsonArgCount("IFNULL", args, 2, 2); err != nil {
		return Value{}, err
	}
	if !scalarIsNull(args[0]) {
		return args[0], nil
	}
	return args[1], nil
}

// coalesceFunc COALESCE(expr, ...)：返回第一个非 NULL 实参，全 NULL 返回 NULL。
func coalesceFunc(args []Value) (Value, error) {
	if err := jsonArgCount("COALESCE", args, 1, -1); err != nil {
		return Value{}, err
	}
	for _, a := range args {
		if !scalarIsNull(a) {
			return a, nil
		}
	}
	return nullValue(), nil
}

// nullifFunc NULLIF(expr1, expr2)：两值相等返回 NULL，否则返回 expr1。
// 比较复用 compareVal（与 WHERE 比较同源），跨类型按数值/文本规则判定。
func nullifFunc(args []Value) (Value, error) {
	if err := jsonArgCount("NULLIF", args, 2, 2); err != nil {
		return Value{}, err
	}
	if scalarIsNull(args[0]) {
		return nullValue(), nil
	}
	if scalarIsNull(args[1]) {
		return args[0], nil
	}
	if compareVal(args[0], args[1]) == 0 {
		return nullValue(), nil
	}
	return args[0], nil
}

// castFunc CAST(expr AS type)：第二实参为 parser 规范化后的目标类型文本
// （如 "INT"、"DECIMAL(12,2)"、"TEXT"），求值时拆分基础类型与精度参数，
// 再按内核五类型（INT / TEXT / DATE / DECIMAL / BLOB）强转。
func castFunc(args []Value) (Value, error) {
	if len(args) != 2 {
		return Value{}, errf("wrong number of arguments to CAST (got %d)", len(args))
	}
	spec := scalarText(args[1])
	base, params := splitTypeSpec(spec)
	typ, ok := canonicalColumnType(base)
	if !ok {
		return Value{}, errf("CAST type %q not supported", spec)
	}
	scale := 0
	if typ == "DECIMAL" && len(params) >= 2 {
		scale = params[1]
	}
	return castValue(typ, scale, args[0])
}

// castValue 按内核五类型做 CAST 的宽松转换（MySQL 语义：CAST 不做严格
// 列类型校验，非法数值前缀按 0 处理而不是报错；这与写入路径的 coerceValue
// 严格模式不同，后者用于列类型契约，不能复用）。
func castValue(typ string, scale int, in Value) (Value, error) {
	if in.Kind == "NULL" {
		return nullValue(), nil
	}
	switch typ {
	case "INT":
		// 向零截断：CAST(1.9 AS SIGNED) = 1、CAST(-1.9 AS SIGNED) = -1。
		return IntVal(int64(looseNumber(scalarText(in)))), nil
	case "DECIMAL":
		if scale <= 0 {
			scale = decScale
		}
		scaled := math.Round(looseNumber(scalarText(in)) * float64(pow10Int64(scale)))
		if math.IsNaN(scaled) || scaled > math.MaxInt64 || scaled < math.MinInt64 {
			return nullValue(), nil
		}
		return decValScaled(int64(scaled), scale), nil
	case "TEXT":
		// v2.3.0 W13-2：BLOB 转文本按原始字节还原（二进制载荷回落大写 hex）。
		return StrVal(in.OutputText()), nil
	case "DATE":
		return Value{Kind: "DATE", S: in.String()}, nil
	case "BLOB":
		// v2.3.0 W13-2：CAST(... AS BINARY/BLOB) 一律把输入当文本取 UTF-8 字节，
		// 不再让 "0a1b" 这类文本被当成 hex 解释（与 MySQL CAST 语义一致）；
		// 输入本身已是 BLOB 时字节不变。
		if in.Kind == "BLOB" {
			return in, nil
		}
		return Value{Kind: "BLOB", S: encodeHex([]byte(in.String()))}, nil
	}
	return Value{}, errf("CAST type %q not supported", typ)
}

// looseNumber 从文本前缀解析数值（允许正负号、整数部分、小数部分），
// 非法前缀返回 0，与 MySQL CAST 的宽松取值口径一致。
func looseNumber(s string) float64 {
	s = strings.TrimSpace(s)
	end := 0
	seenDot := false
	if len(s) > 0 && (s[0] == '+' || s[0] == '-') {
		end = 1
	}
	for end < len(s) {
		c := s[end]
		if c >= '0' && c <= '9' {
			end++
			continue
		}
		if c == '.' && !seenDot {
			seenDot = true
			end++
			continue
		}
		break
	}
	if end == 0 || (end == 1 && (s[0] == '+' || s[0] == '-')) {
		return 0
	}
	f, err := strconv.ParseFloat(s[:end], 64)
	if err != nil {
		return 0
	}
	return f
}

// splitTypeSpec 拆分 "DECIMAL(12,2)" 形式的目标类型文本为
// 基础类型名与整型参数列表；无括号时参数为空。
func splitTypeSpec(spec string) (string, []int) {
	s := strings.TrimSpace(spec)
	open := strings.IndexByte(s, '(')
	if open < 0 {
		return s, nil
	}
	base := strings.TrimSpace(s[:open])
	inner := strings.TrimSuffix(strings.TrimSpace(s[open+1:]), ")")
	var params []int
	for _, part := range strings.Split(inner, ",") {
		n, err := strconv.Atoi(strings.TrimSpace(part))
		if err != nil {
			continue
		}
		params = append(params, n)
	}
	return base, params
}
