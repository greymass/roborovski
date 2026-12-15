package logger

import (
	"bytes"
	"strings"
	"testing"
)

func newTestLogger(buf *bytes.Buffer) *Logger {
	return &Logger{output: buf, minLevel: LevelInfo}
}

func TestEnableCategoriesBypassesFilter(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)
	l.SetCategoryFilter([]string{"startup"})
	l.EnableCategories("profiler")

	l.Printf("profiler", "report")
	l.Printf("sync", "hidden")
	l.Printf("startup", "shown")

	out := buf.String()
	if !strings.Contains(out, "profiler report") || !strings.Contains(out, "startup shown") {
		t.Fatalf("enabled and filtered categories missing: %q", out)
	}
	if strings.Contains(out, "hidden") {
		t.Fatalf("category outside filter printed: %q", out)
	}
}

func TestEnableCategoriesBypassesLevel(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)
	l.EnableCategories("debug-timing")

	l.Printf("debug-timing", "timing line")
	l.Printf("debug-other", "hidden")

	out := buf.String()
	if !strings.Contains(out, "debug-timing timing line") {
		t.Fatalf("enabled debug category missing under empty filter: %q", out)
	}
	if strings.Contains(out, "hidden") {
		t.Fatalf("debug category printed at info level: %q", out)
	}
}

func TestEnableCategoriesSurvivesFilterChange(t *testing.T) {
	var buf bytes.Buffer
	l := newTestLogger(&buf)
	l.EnableCategories("slice")
	l.SetCategoryFilter([]string{"startup"})

	l.Printf("slice", "created")
	if !strings.Contains(buf.String(), "slice created") {
		t.Fatalf("enabled category lost after SetCategoryFilter: %q", buf.String())
	}
}

func TestIsCategoryEnabledCountsEnabledCategories(t *testing.T) {
	defer func() {
		defaultLogger.SetCategoryFilter(nil)
		defaultLogger.enabled = nil
	}()
	SetCategoryFilter([]string{"startup"})
	EnableCategories("profiler")
	if !IsCategoryEnabled("profiler") {
		t.Fatal("IsCategoryEnabled(profiler) = false after EnableCategories")
	}
	if IsCategoryEnabled("sync") {
		t.Fatal("IsCategoryEnabled(sync) = true outside the filter")
	}
}
