package main

import (
	"bytes"
	"strings"
	"testing"
	"time"
)

func TestRetentionArguments(t *testing.T) {
	now := time.Date(2026, 1, 5, 0, 0, 0, 0, time.UTC)
	request, err := parse(strings.Fields("-feed mempool -before 2026-01-03T16:00:00-08:00"), now)
	if err != nil || request.Apply || request.Batch != 1000 || !request.Before.Equal(now.Add(-24*time.Hour)) {
		t.Fatalf("%+v %v", request, err)
	}
	request, err = parse(strings.Fields("-apply --feed=templates -before=2020-01-01T00:00:00.123456Z -batch=10000"), now)
	if err != nil || !request.Apply || request.Batch != 10000 {
		t.Fatalf("%+v %v", request, err)
	}
	const base = "-feed mempool -before 2020-01-01T00:00:00Z"
	for _, argv := range []string{"", "-feed templates", "-before 2020-01-01T00:00:00Z", "-feed difficulty -before 2020-01-01T00:00:00Z",
		base + " -feed templates", base + " -before=2022-01-01T00:00:00Z", base + " -apply -apply", base + " -batch 0",
		base + " -batch 10001", base + " -batch -1", base + " -apply false", base + " extra", base + " -postgres-dsn PRIVATE",
		"-feed mempool -before 2026-01-04T00:00:00.000001Z", "-feed mempool -before now",
		"-feed mempool -before 2020-01-01", "-feed mempool -before 2020-01-01T00:00:00+24:00",
		"-feed mempool -before 2020-01-01T00:00:00.1234567Z", "-feed mempool -before 2020-01-01T00:00:00,123Z",
	} {
		if _, err := parse(strings.Fields(argv), now); err == nil {
			t.Errorf("accepted %q", argv)
		}
	}
}

func TestRetentionCommandErrors(t *testing.T) {
	const args = "-feed mempool -before 2020-01-01T00:00:00Z"
	for _, tc := range []struct {
		args, dsn string
		code      int
	}{
		{"-help", "PRIVATE", 0}, {args, "", 2}, {args, "   ", 2}, {args, "postgres://%PRIVATE", 1},
		{args + " -postgres-dsn PRIVATE", "PRIVATE", 2}, {args + " -batch=PRIVATE", "PRIVATE", 2},
	} {
		var output bytes.Buffer
		got := run(t.Context(), strings.Fields(tc.args), tc.dsn, &output, &output)
		if got != tc.code || strings.Contains(output.String(), "PRIVATE") || output.Len() == 0 || output.Len() > 1024 {
			t.Errorf("code=%d, output length=%d", got, output.Len())
		}
	}
}
