// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package topology

import (
	"context"
	"fmt"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
)

// Exporter inserts topology snapshots on the agent's existing ClickHouse
// connection. It does not use the log queue, the cursor, or the WAL.
type Exporter struct {
	conn     preparer
	database string
	timeout  time.Duration
	procVals []any
	connVals []any
}

type preparer interface {
	PrepareBatch(ctx context.Context, query string, opts ...driver.PrepareBatchOption) (driver.Batch, error)
}

// NewExporter binds snapshot inserts to database.
func NewExporter(conn preparer, database string, timeout time.Duration) *Exporter {
	return &Exporter{
		conn:     conn,
		database: database,
		timeout:  timeout,
		procVals: make([]any, 11),
		connVals: make([]any, 20),
	}
}

// Insert sends one changed sample. A failure leaves the decision to retry
// with the caller; nothing is spooled.
func (e *Exporter) Insert(ctx context.Context, procs []ProcessRow, conns []ConnRow) error {
	if e == nil || e.conn == nil {
		return fmt.Errorf("topology: no clickhouse connection")
	}
	ctx, cancel := context.WithTimeout(ctx, e.timeout)
	defer cancel()
	if err := insertRows(ctx, e.conn, e.procVals, processInsert(e.database), len(procs), func(i int) {
		row := &procs[i]
		e.procVals[0] = row.Timestamp
		e.procVals[1] = row.Bucket
		e.procVals[2] = row.Job
		e.procVals[3] = row.Allocation
		e.procVals[4] = row.Host
		e.procVals[5] = row.SourceIP
		e.procVals[6] = row.Container
		e.procVals[7] = row.Cgroup
		e.procVals[8] = row.PID
		e.procVals[9] = row.PPID
		e.procVals[10] = row.Comm
	}); err != nil {
		return fmt.Errorf("topology: insert processes: %w", err)
	}
	if err := insertRows(ctx, e.conn, e.connVals, connectionInsert(e.database), len(conns), func(i int) {
		row := &conns[i]
		e.connVals[0] = row.Timestamp
		e.connVals[1] = row.Host
		e.connVals[2] = row.SourceIP
		e.connVals[3] = row.SrcBucket
		e.connVals[4] = row.SrcJob
		e.connVals[5] = row.SrcAllocation
		e.connVals[6] = row.SrcContainer
		e.connVals[7] = row.SrcPID
		e.connVals[8] = row.SrcComm
		e.connVals[9] = row.DstBucket
		e.connVals[10] = row.DstJob
		e.connVals[11] = row.DstAllocation
		e.connVals[12] = row.DstContainer
		e.connVals[13] = row.DstPID
		e.connVals[14] = row.DstComm
		e.connVals[15] = row.SrcAddr
		e.connVals[16] = row.SrcPort
		e.connVals[17] = row.DstAddr
		e.connVals[18] = row.DstPort
		e.connVals[19] = row.Proto
	}); err != nil {
		return fmt.Errorf("topology: insert connections: %w", err)
	}
	return nil
}

func insertRows(ctx context.Context, conn preparer, vals []any, query string, n int, fill func(int)) error {
	if n == 0 {
		return nil
	}
	batch, err := conn.PrepareBatch(ctx, query)
	if err != nil {
		return err
	}
	defer func() { _ = batch.Close() }()
	for i := 0; i < n; i++ {
		fill(i)
		if err := batch.Append(vals...); err != nil {
			return err
		}
	}
	return batch.Send()
}

func processInsert(database string) string {
	return "INSERT INTO `" + database + "`.`processes` " +
		"(Timestamp, Bucket, Job, Allocation, Host, SourceIP, Container, CgroupID, PID, PPID, Comm)"
}

func connectionInsert(database string) string {
	return "INSERT INTO `" + database + "`.`connections` " +
		"(Timestamp, Host, SourceIP, SrcBucket, SrcJob, SrcAllocation, SrcContainer, SrcPID, SrcComm, " +
		"DstBucket, DstJob, DstAllocation, DstContainer, DstPID, DstComm, " +
		"SrcIP, SrcPort, DstIP, DstPort, Proto)"
}
