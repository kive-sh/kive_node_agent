// Package severity classifies a raw log line into OpenTelemetry severity.
//
// The patterns mirror the transform/enrich rules the otel_collector used to
// apply, so Observe's "errors" preset (lowerUTF8(SeverityText) = 'error')
// keeps selecting the same lines now that the collector is out of the path.
package severity

import "regexp"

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

var (
	reBracketFatal = regexp.MustCompile(`(?i)\[(FATAL|CRITICAL)\]`)
	reBracketError = regexp.MustCompile(`(?i)\[ERROR\]`)
	reBracketWarn  = regexp.MustCompile(`(?i)\[(WARN|WARNING)\]`)
	reBracketDebug = regexp.MustCompile(`(?i)\[(DEBUG|TRACE)\]`)

	reJSONFatal = regexp.MustCompile(`(?i)"level"\s*:\s*"(fatal|critical)"`)
	reJSONError = regexp.MustCompile(`(?i)"level"\s*:\s*"error"`)
	reJSONWarn  = regexp.MustCompile(`(?i)"level"\s*:\s*"(warn|warning)"`)
	reJSONDebug = regexp.MustCompile(`(?i)"level"\s*:\s*"(debug|trace)"`)
)

// Classify returns the severity text and number for a log body. Highest
// severity wins, so a line mentioning both FATAL and ERROR reports FATAL.
// Anything unrecognized is INFO, matching the collector's default.
func Classify(body string) (string, uint8) {
	// Each regexp is guarded by an allocation-free substring probe: the vast
	// majority of lines carry no level marker at all and should not pay for a
	// regexp scan.
	if containsFold(body, "fatal") || containsFold(body, "critical") {
		if reBracketFatal.MatchString(body) || reJSONFatal.MatchString(body) {
			return TextFatal, NumberFatal
		}
	}
	if containsFold(body, "error") {
		if reBracketError.MatchString(body) || reJSONError.MatchString(body) {
			return TextError, NumberError
		}
	}
	if containsFold(body, "warn") {
		if reBracketWarn.MatchString(body) || reJSONWarn.MatchString(body) {
			return TextWarn, NumberWarn
		}
	}
	if containsFold(body, "debug") || containsFold(body, "trace") {
		if reBracketDebug.MatchString(body) || reJSONDebug.MatchString(body) {
			return TextDebug, NumberDebug
		}
	}
	return TextInfo, NumberInfo
}

// containsFold reports whether sub appears in s, ignoring ASCII case, without
// allocating. Log bodies are hot enough that strings.ToLower is not acceptable.
func containsFold(s, sub string) bool {
	n := len(sub)
	if n == 0 {
		return true
	}
	if n > len(s) {
		return false
	}
	first := lowerASCII(sub[0])
	for i := 0; i+n <= len(s); i++ {
		if lowerASCII(s[i]) != first {
			continue
		}
		j := 1
		for ; j < n; j++ {
			if lowerASCII(s[i+j]) != lowerASCII(sub[j]) {
				break
			}
		}
		if j == n {
			return true
		}
	}
	return false
}

func lowerASCII(b byte) byte {
	if b >= 'A' && b <= 'Z' {
		return b + ('a' - 'A')
	}
	return b
}
