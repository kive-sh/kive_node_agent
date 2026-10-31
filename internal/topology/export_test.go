// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package topology

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// fakeBatch embeds driver.Batch so methods the exporter does not call stay
// promoted. The driver adds methods in minor releases.
type fakeBatch struct {
	driver.Batch
	rows int
	fail bool
}

func (b *fakeBatch) Append(_ ...any) error {
	b.rows++
	return nil
}
func (b *fakeBatch) Send() error {
	if b.fail {
		return errors.New("send failed")
	}
	return nil
}
func (b *fakeBatch) Close() error { return nil }
func (b *fakeBatch) Abort() error { return nil }

type fakeCH struct {
	queries []string
	batches []*fakeBatch
	failOn  string
}

func (f *fakeCH) PrepareBatch(_ context.Context, query string, _ ...driver.PrepareBatchOption) (driver.Batch, error) {
	f.queries = append(f.queries, query)
	b := &fakeBatch{fail: f.failOn != "" && strings.Contains(query, f.failOn)}
	f.batches = append(f.batches, b)
	return b, nil
}

func TestInsertUsesBothTables(t *testing.T) {
	ch := &fakeCH{}
	exp := NewExporter(ch, "kive", time.Second)
	now := time.Unix(10, 0).UTC()
	err := exp.Insert(context.Background(), []ProcessRow{{
		Timestamp: now, Bucket: "bkt", Job: "postgres", Host: "w", PID: 4, Comm: "postgres",
	}}, []ConnRow{{
		Timestamp: now, Host: "w", SrcPID: 4, DstPID: 8, Proto: "tcp",
	}})
	if err != nil {
		t.Fatal(err)
	}
	if len(ch.queries) != 2 {
		t.Fatalf("queries = %d, want 2", len(ch.queries))
	}
	if !strings.Contains(ch.queries[0], "`kive`.`processes`") || !strings.Contains(ch.queries[1], "`kive`.`connections`") {
		t.Fatalf("queries = %v", ch.queries)
	}
	if ch.batches[0].rows != 1 || ch.batches[1].rows != 1 {
		t.Fatalf("rows = %d %d", ch.batches[0].rows, ch.batches[1].rows)
	}
}

func TestInsertFailureDoesNotHideTheError(t *testing.T) {
	ch := &fakeCH{failOn: "connections"}
	exp := NewExporter(ch, "kive", time.Second)
	err := exp.Insert(context.Background(), nil, []ConnRow{{Proto: "tcp"}})
	if err == nil || !strings.Contains(err.Error(), "connections") {
		t.Fatalf("err = %v", err)
	}
}

func TestRestoreRetriesTheSample(t *testing.T) {
	s := NewState()
	ev := connect(3, 1, "curl", v4("10.0.0.1", 9, "1.1.1.1", 443))
	s.Apply(&ev)
	_, _, closed, ok := s.Take(time.Unix(1, 0), "w", "10.0.0.1")
	if !ok {
		t.Fatal("expected a sample")
	}
	s.Restore(closed)
	if _, _, _, ok := s.Take(time.Unix(2, 0), "w", "10.0.0.1"); !ok {
		t.Fatal("failed insert should be retried")
	}
}
