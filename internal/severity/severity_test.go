// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package severity

import (
	"strings"
	"testing"
)

func TestClassify(t *testing.T) {
	cases := []struct {
		name       string
		body       string
		wantText   string
		wantNumber uint8
	}{
		{"bracket error", "2026-01-01 [ERROR] connection refused", TextError, NumberError},
		{"bracket error lowercase", "[error] connection refused", TextError, NumberError},
		{"bracket error mixed case", "[ErRoR] connection refused", TextError, NumberError},
		{"bracket fatal", "[FATAL] cannot continue", TextFatal, NumberFatal},
		{"bracket critical", "[CRITICAL] disk gone", TextFatal, NumberFatal},
		{"bracket warn", "[WARN] retrying", TextWarn, NumberWarn},
		{"bracket warning", "[WARNING] retrying", TextWarn, NumberWarn},
		{"bracket debug", "[DEBUG] entering loop", TextDebug, NumberDebug},
		{"bracket trace", "[TRACE] span opened", TextDebug, NumberDebug},

		{"json error", `{"level":"error","msg":"boom"}`, TextError, NumberError},
		{"json error spaced", `{"level" : "error"}`, TextError, NumberError},
		{"json fatal", `{"level":"fatal","msg":"boom"}`, TextFatal, NumberFatal},
		{"json critical", `{"level":"critical"}`, TextFatal, NumberFatal},
		{"json warn", `{"level":"warn"}`, TextWarn, NumberWarn},
		{"json debug", `{"level":"debug"}`, TextDebug, NumberDebug},

		{"logfmt error", "2026-09-08T17:55:37.313Z level=error upstream refused", TextError, NumberError},
		{"logfmt error quoted", `service=foo level="error"`, TextError, NumberError},
		{"logfmt severity warn", "severity=warn retrying", TextWarn, NumberWarn},
		{"logfmt lvl debug", "lvl=debug trace on", TextDebug, NumberDebug},

		{"log4j warn", "2026-09-08 13:55:37,313 [myid:] - WARN [SendWorker:3] - Send worker leaving thread", TextWarn, NumberWarn},
		{"python error", "2026-09-08 10:00:00,000 ERROR root: boom", TextError, NumberError},

		{"jvm exception", "java.lang.InterruptedException: null", TextError, NumberError},
		{"jvm exception with stack", "java.lang.InterruptedException: null\nat org.apache.zookeeper.server.quorum.QuorumCnxManager.run(QuorumCnxManager.java:1274)", TextError, NumberError},
		{"python traceback", "Traceback (most recent call last):", TextError, NumberError},
		{"go panic", "panic: boom", TextError, NumberError},
		{"go goroutine", "goroutine 1 [running]:", TextError, NumberError},
		{"caused by", "Caused by: java.io.IOException: reset", TextError, NumberError},

		{"default is info", "just a normal line", TextInfo, NumberInfo},
		{"empty", "", TextInfo, NumberInfo},
		{"info stays info", `{"level":"info","msg":"ready"}`, TextInfo, NumberInfo},

		// The word alone must not trigger a level: log bodies mention errors
		// constantly without being error records.
		{"bare word error", "no errors were found", TextInfo, NumberInfo},
		{"bare word fatal", "the fatal flaw in this design", TextInfo, NumberInfo},
		{"error in prose", "handling error gracefully", TextInfo, NumberInfo},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			text, number := Classify(tc.body)
			if text != tc.wantText || number != tc.wantNumber {
				t.Fatalf("Classify(%q) = (%s, %d), want (%s, %d)",
					tc.body, text, number, tc.wantText, tc.wantNumber)
			}
		})
	}
}

// A line carrying several markers must report the most severe one, so an
// errors-only view never hides a fatal.
func TestClassifyPrecedence(t *testing.T) {
	cases := []struct {
		body string
		want string
	}{
		{"[ERROR] preceded [FATAL] shutdown", TextFatal},
		{"[WARN] then [ERROR]", TextError},
		{"[DEBUG] then [WARN]", TextWarn},
		{`{"level":"warn"} [ERROR] mixed`, TextError},
	}
	for _, tc := range cases {
		if got, _ := Classify(tc.body); got != tc.want {
			t.Errorf("Classify(%q) = %s, want %s", tc.body, got, tc.want)
		}
	}
}

// Observe's errors preset is lowerUTF8(SeverityText) = 'error', so the exact
// text for error records is a contract with the UI.
func TestErrorTextMatchesObservePreset(t *testing.T) {
	text, _ := Classify("[ERROR] boom")
	if text != "ERROR" {
		t.Fatalf("error severity text is %q; Observe lowercases it and compares against 'error'", text)
	}
}

// The scanner replaced a set of regexps, so the shapes those patterns accepted
// and rejected are worth pinning directly.
func TestClassifyScannerEdges(t *testing.T) {
	cases := []struct {
		name string
		body string
		want string
	}{
		{"level name must fill the brackets", "[ERRORS] not a level", TextInfo},
		{"bracket must close", "[ERROR unterminated", TextInfo},
		{"empty brackets", "[] []", TextInfo},
		{"bracket after other brackets", "[app] [main] [ERROR] boom", TextError},
		{"json value must fill the quotes", `{"level":"errors"}`, TextInfo},
		{"json key must be exactly level", `{"loglevel":"error"}`, TextInfo},
		{"json key is case insensitive", `{"LEVEL":"error"}`, TextError},
		{"json tolerates tabs around the colon", "{\"level\"\t:\t\"error\"}", TextError},
		{"json value must be quoted", `{"level":error}`, TextInfo},
		{"second level field still counts", `{"level":"info","level":"error"}`, TextError},
		{"level word alone is not a level", `level error`, TextInfo},
		{"stray stack frame stays info", "at org.apache.zookeeper.server.quorum.QuorumCnxManager.run(QuorumCnxManager.java:1274)", TextInfo},
		{"info header stack with error word stays info", "2026-09-08 10:00:00 INFO starting\nat com.example.ErrorHandler.run", TextInfo},
		{"logfmt unknown key ignored", `loglevel=error`, TextInfo},
		{"trailing quote only", `unterminated "`, TextInfo},
		{"a long run of brackets stays info", strings.Repeat("[x]", 500), TextInfo},
		{"a long run of quotes stays info", strings.Repeat(`"a"`, 500), TextInfo},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got, _ := Classify(tc.body); got != tc.want {
				t.Fatalf("Classify(%q) = %s, want %s", tc.body, got, tc.want)
			}
		})
	}
}

func TestLevelFromWord(t *testing.T) {
	cases := map[string]uint8{
		"error":    NumberError,
		"ERROR":    NumberError,
		"ErRoR":    NumberError,
		"fatal":    NumberFatal,
		"critical": NumberFatal,
		"warn":     NumberWarn,
		"warning":  NumberWarn,
		"debug":    NumberDebug,
		"trace":    NumberDebug,
		"info":     0,
		"err":      0,
		"errors":   0,
		"":         0,
	}
	for word, want := range cases {
		if got := levelFromWord(word); got != want {
			t.Errorf("levelFromWord(%q) = %d, want %d", word, got, want)
		}
	}
}

func BenchmarkClassifyPlainLine(b *testing.B) {
	line := `10.0.0.4 - - [01/Jan/2026:00:00:00 +0000] "GET /health HTTP/1.1" 200 12`
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		Classify(line)
	}
}

func BenchmarkClassifyLongPlainLine(b *testing.B) {
	line := strings.Repeat("the quick brown fox jumps over the lazy dog ", 100)
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		Classify(line)
	}
}

func BenchmarkClassifyJSONError(b *testing.B) {
	line := `{"ts":"2026-01-01T00:00:00Z","level":"error","msg":"upstream refused","attempt":3}`
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		Classify(line)
	}
}

func BenchmarkClassifyBracketWarn(b *testing.B) {
	line := "2026-01-01 12:00:00 [WARN] retrying connection to 10.0.0.5:9000"
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		Classify(line)
	}
}
