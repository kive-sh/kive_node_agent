package severity

import "testing"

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

func TestContainsFold(t *testing.T) {
	cases := []struct {
		s, sub string
		want   bool
	}{
		{"hello ERROR world", "error", true},
		{"hello error world", "ERROR", true},
		{"ErRoR", "error", true},
		{"err", "error", false},
		{"", "error", false},
		{"anything", "", true},
		{"error", "error", true},
		{"xxerrox", "error", false},
	}
	for _, tc := range cases {
		if got := containsFold(tc.s, tc.sub); got != tc.want {
			t.Errorf("containsFold(%q, %q) = %v, want %v", tc.s, tc.sub, got, tc.want)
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
