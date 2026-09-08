// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

// Package severity classifies a raw log line into a severity name and number.
//
// Observe's "errors" preset compares lowerUTF8(SeverityText) against 'error',
// so the classifier recognises explicit level markers in brackets ("[ERROR]"),
// JSON ("level":"error"), logfmt (level=error), uppercase header tokens
// (Log4j " - WARN", Python " ERROR root:"), and exception records whose first
// line is a JVM, Python, or Go panic without any level token.
//
// It is hand-written rather than regexp-based because it runs on every line the
// agent reads, and the regexp form cost tens of microseconds on a long line that
// carried no level at all — the overwhelmingly common case.
package severity

import "strings"

// OpenTelemetry severity numbers.
const (
	NumberDebug uint8 = 5
	NumberInfo  uint8 = 9
	NumberWarn  uint8 = 13
	NumberError uint8 = 17
	NumberFatal uint8 = 21
)

// Severity text values. ClickHouse stores these in a LowCardinality column and
// Observe compares them lowercased, so the exact casing here is not load
// bearing, but it matches what the collector wrote.
const (
	TextDebug = "DEBUG"
	TextInfo  = "INFO"
	TextWarn  = "WARN"
	TextError = "ERROR"
	TextFatal = "FATAL"
)

// maxLevelWord is the longest level name recognized ("critical"), which bounds
// how far either scan reads past a candidate delimiter.
const maxLevelWord = 8

// jsonLevelKey is the field name, quotes included, that introduces a JSON level.
const jsonLevelKey = `"level"`

// Classify returns the severity text and number for a log body. Highest
// severity wins, so a line mentioning both FATAL and ERROR reports FATAL.
// Anything unrecognized is INFO, matching the collector's default.
func Classify(body string) (string, uint8) {
	number := structuredLevel(body)
	if number == 0 {
		if n := exceptionLevel(firstLine(body)); n > 0 {
			number = n
		}
	}

	switch number {
	case NumberFatal:
		return TextFatal, NumberFatal
	case NumberError:
		return TextError, NumberError
	case NumberWarn:
		return TextWarn, NumberWarn
	case NumberDebug:
		return TextDebug, NumberDebug
	default:
		return TextInfo, NumberInfo
	}
}

// structuredLevel returns the most severe explicit level marker in body.
func structuredLevel(body string) uint8 {
	number := bracketLevel(body)
	if number < NumberFatal {
		if n := jsonLevel(body); n > number {
			number = n
		}
	}
	if number < NumberFatal {
		if n := logfmtLevel(body); n > number {
			number = n
		}
	}
	if number < NumberFatal {
		if n := headerTokenLevel(firstLine(body)); n > number {
			number = n
		}
	}
	return number
}

// bracketLevel finds the most severe bracketed level name, as in "[ERROR]".
//
// Candidates are located with IndexByte, which is vectorized, so a line with no
// brackets costs one pass over the bytes and nothing else.
func bracketLevel(body string) uint8 {
	var best uint8
	for i := 0; i < len(body); {
		j := strings.IndexByte(body[i:], '[')
		if j < 0 {
			return best
		}
		open := i + j
		word, end, ok := wordUntil(body, open+1, ']')
		if !ok {
			i = open + 1
			continue
		}
		if n := levelFromWord(word); n > best {
			if best = n; best == NumberFatal {
				return best
			}
		}
		i = end
	}
	return best
}

// jsonLevel finds the most severe `"level": "name"` field. Whitespace around the
// colon is tolerated, matching the \s* the collector's pattern allowed.
func jsonLevel(body string) uint8 {
	var best uint8
	for i := 0; i+len(jsonLevelKey) <= len(body); {
		j := strings.IndexByte(body[i:], '"')
		if j < 0 {
			return best
		}
		at := i + j
		i = at + 1
		if at+len(jsonLevelKey) > len(body) ||
			body[at+len(jsonLevelKey)-1] != '"' ||
			!equalFold(body[at+1:at+len(jsonLevelKey)-1], "level") {
			continue
		}

		k := skipSpace(body, at+len(jsonLevelKey))
		if k >= len(body) || body[k] != ':' {
			continue
		}
		k = skipSpace(body, k+1)
		if k >= len(body) || body[k] != '"' {
			continue
		}
		word, end, ok := wordUntil(body, k+1, '"')
		if !ok {
			continue
		}
		if n := levelFromWord(word); n > best {
			if best = n; best == NumberFatal {
				return best
			}
		}
		i = end
	}
	return best
}

// logfmtLevel finds the most severe logfmt field such as level=error or
// severity="warn". Keys are matched case-insensitively.
func logfmtLevel(body string) uint8 {
	var best uint8
	for i := 0; i < len(body); i++ {
		if body[i] != '=' {
			continue
		}
		keyStart := i
		for keyStart > 0 && isLogfmtKeyChar(body[keyStart-1]) {
			keyStart--
		}
		if keyStart == i || (keyStart > 0 && isLogfmtKeyChar(body[keyStart-1])) {
			continue
		}
		key := body[keyStart:i]
		if !isLogfmtKey(key) {
			continue
		}

		k := skipSpace(body, i+1)
		word, end, ok := logfmtValue(body, k)
		if !ok {
			continue
		}
		if n := levelFromWord(word); n > best {
			if best = n; best == NumberFatal {
				return best
			}
		}
		i = end - 1
	}
	return best
}

func isLogfmtKey(key string) bool {
	switch len(key) {
	case 3:
		return equalFold(key, "lvl")
	case 5:
		return equalFold(key, "level")
	case 8:
		return equalFold(key, "severity")
	}
	return false
}

func isLogfmtKeyChar(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-'
}

func logfmtValue(s string, start int) (string, int, bool) {
	if start >= len(s) {
		return "", 0, false
	}
	if s[start] == '"' {
		return wordUntil(s, start+1, '"')
	}
	end := start
	for end < len(s) {
		switch s[end] {
		case ' ', '\t', ',', '\n', '\r', '\v', '\f':
			return s[start:end], end, true
		default:
			end++
		}
	}
	if end == start {
		return "", 0, false
	}
	return s[start:end], end, true
}

// headerTokenLevel finds the most severe all-caps level token on a single line,
// as in Log4j " - WARN [" or Python " ERROR root:".
func headerTokenLevel(line string) uint8 {
	var best uint8
	for i := 0; i < len(line); {
		if line[i] < 'A' || line[i] > 'Z' {
			i++
			continue
		}
		// An unclosed bracket such as "[ERROR unterminated" is not a level.
		if i > 0 && line[i-1] == '[' {
			i++
			continue
		}
		start := i
		for i < len(line) && line[i] >= 'A' && line[i] <= 'Z' {
			i++
		}
		if n := levelFromWord(line[start:i]); n > best {
			if best = n; best == NumberFatal {
				return best
			}
		}
	}
	return best
}

// exceptionLevel classifies a first line that carries no explicit level token
// but is clearly an exception or panic record.
func exceptionLevel(line string) uint8 {
	line = strings.TrimSpace(line)
	if line == "" {
		return 0
	}
	if hasPrefixFold(line, "Caused by:") {
		return NumberError
	}
	if strings.HasPrefix(line, "Traceback (") {
		return NumberError
	}
	if strings.HasPrefix(line, "panic:") {
		return NumberError
	}
	if goroutinePanic(line) {
		return NumberError
	}
	if jvmException(line) {
		return NumberError
	}
	return 0
}

func goroutinePanic(line string) bool {
	if !strings.HasPrefix(line, "goroutine ") {
		return false
	}
	i := len("goroutine ")
	for i < len(line) && line[i] >= '0' && line[i] <= '9' {
		i++
	}
	return i > len("goroutine ") && strings.HasPrefix(line[i:], " [")
}

func jvmException(line string) bool {
	for _, suffix := range []string{"Exception", "Error", "Throwable"} {
		j := strings.LastIndex(line, suffix)
		if j <= 0 {
			continue
		}
		rest := line[j+len(suffix):]
		if rest != "" && rest[0] != ':' && rest[0] != ' ' {
			continue
		}
		return true
	}
	return false
}

func firstLine(body string) string {
	if i := strings.IndexByte(body, '\n'); i >= 0 {
		return body[:i]
	}
	return body
}

func hasPrefixFold(s, prefix string) bool {
	if len(s) < len(prefix) {
		return false
	}
	for i := 0; i < len(prefix); i++ {
		c := s[i]
		p := prefix[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if p >= 'A' && p <= 'Z' {
			p += 'a' - 'A'
		}
		if c != p {
			return false
		}
	}
	return true
}

// wordUntil returns the run of bytes from start up to close, and the offset just
// past it. It gives up beyond maxLevelWord so a line full of brackets or quotes
// cannot make the scan quadratic.
func wordUntil(s string, start int, close byte) (string, int, bool) {
	limit := start + maxLevelWord + 1
	if limit > len(s) {
		limit = len(s)
	}
	for i := start; i < limit; i++ {
		if s[i] == close {
			return s[start:i], i + 1, true
		}
	}
	return "", 0, false
}

func skipSpace(s string, i int) int {
	for i < len(s) {
		switch s[i] {
		case ' ', '\t', '\n', '\v', '\f', '\r':
			i++
		default:
			return i
		}
	}
	return i
}

// levelFromWord maps a level name onto its severity number, or 0 when the word
// is not a level. Matching is ASCII case-insensitive.
func levelFromWord(word string) uint8 {
	switch len(word) {
	case 4:
		if equalFold(word, "warn") {
			return NumberWarn
		}
	case 5:
		switch {
		case equalFold(word, "fatal"):
			return NumberFatal
		case equalFold(word, "error"):
			return NumberError
		case equalFold(word, "debug"), equalFold(word, "trace"):
			return NumberDebug
		}
	case 7:
		if equalFold(word, "warning") {
			return NumberWarn
		}
	case 8:
		if equalFold(word, "critical") {
			return NumberFatal
		}
	}
	return 0
}

// equalFold compares s against an all-lowercase ASCII literal without
// allocating. strings.EqualFold would also work but pays for UTF-8 folding that
// no level name needs.
func equalFold(s, lower string) bool {
	if len(s) != len(lower) {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if c >= 'A' && c <= 'Z' {
			c += 'a' - 'A'
		}
		if c != lower[i] {
			return false
		}
	}
	return true
}
