// Copyright 2026 Kiruba Sankar Swaminathan
// SPDX-License-Identifier: Apache-2.0

package dockerlogs

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
)

// Stream names written to the ClickHouse Stream column.
const (
	StreamStdout = "stdout"
	StreamStderr = "stderr"
)

// frameHeaderLen is Docker's multiplexed frame header: one stream-type byte,
// three padding bytes, then a big-endian uint32 payload length.
const frameHeaderLen = 8

// chunkSize bounds a single read from the log stream.
const chunkSize = 32 * 1024

var chunkPool = sync.Pool{
	New: func() any {
		b := make([]byte, chunkSize)
		return &b
	},
}

// lineFunc receives one complete log line. The slice is only valid for the
// duration of the call; implementations must copy anything they retain.
type lineFunc func(stream string, line []byte, truncated bool) error

// lineAcc reassembles lines from arbitrary byte chunks.
//
// A frame can hold several lines, a partial line, or the tail of a line that
// started in a previous frame, so line splitting cannot be done per frame. The
// accumulator also enforces the line cap: once a line exceeds maxLine the
// remainder is discarded rather than grown, which is what keeps a container
// emitting one enormous line from pulling the agent past its heap limit.
type lineAcc struct {
	buf       []byte
	maxLine   int
	overflow  bool
	truncated bool
}

func newLineAcc(maxLine int) *lineAcc {
	return &lineAcc{buf: make([]byte, 0, 512), maxLine: maxLine}
}

func (a *lineAcc) add(p []byte, stream string, emit lineFunc) error {
	for len(p) > 0 {
		i := bytes.IndexByte(p, '\n')
		if i < 0 {
			a.appendBytes(p)
			return nil
		}
		a.appendBytes(p[:i])
		if err := a.flushLine(stream, emit); err != nil {
			return err
		}
		p = p[i+1:]
	}
	return nil
}

func (a *lineAcc) appendBytes(p []byte) {
	if a.overflow {
		return
	}
	if room := a.maxLine - len(a.buf); len(p) > room {
		a.buf = append(a.buf, p[:room]...)
		a.overflow = true
		a.truncated = true
		return
	}
	a.buf = append(a.buf, p...)
}

func (a *lineAcc) flushLine(stream string, emit lineFunc) error {
	line := a.buf
	if n := len(line); n > 0 && line[n-1] == '\r' {
		line = line[:n-1]
	}
	truncated := a.truncated

	a.buf = a.buf[:0]
	a.overflow = false
	a.truncated = false

	if len(line) == 0 {
		return nil
	}
	return emit(stream, line, truncated)
}

// flush emits a trailing line that never received its newline, which is what a
// stream ending mid-line looks like.
func (a *lineAcc) flush(stream string, emit lineFunc) error {
	if len(a.buf) == 0 {
		return nil
	}
	return a.flushLine(stream, emit)
}

// readMultiplexed decodes Docker's framed stream, preserving stdout/stderr
// attribution per line.
//
// This is deliberately not stdcopy.StdCopy: that helper copies into two
// io.Writers, which loses the association between a line and its stream once
// frames split lines, and gives no place to enforce the line cap.
//
// A clean end of stream returns nil; the caller decides whether to reconnect.
func readMultiplexed(r io.Reader, maxLine int, emit lineFunc) error {
	var header [frameHeaderLen]byte
	stdout := newLineAcc(maxLine)
	stderr := newLineAcc(maxLine)

	chunkPtr := chunkPool.Get().(*[]byte)
	defer chunkPool.Put(chunkPtr)
	chunk := *chunkPtr

	finish := func(cause error) error {
		if err := stdout.flush(StreamStdout, emit); err != nil {
			return err
		}
		if err := stderr.flush(StreamStderr, emit); err != nil {
			return err
		}
		return cause
	}

	for {
		if _, err := io.ReadFull(r, header[:]); err != nil {
			if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
				return finish(nil)
			}
			return finish(err)
		}

		var acc *lineAcc
		var stream string
		switch header[0] {
		case 0, 1: // stdin echo is reported as stdout by the daemon
			acc, stream = stdout, StreamStdout
		case 2:
			acc, stream = stderr, StreamStderr
		default:
			return finish(fmt.Errorf("dockerlogs: unrecognized stream header byte %d", header[0]))
		}

		remaining := int(binary.BigEndian.Uint32(header[4:8]))
		for remaining > 0 {
			n := chunkSize
			if remaining < n {
				n = remaining
			}
			read, err := r.Read(chunk[:n])
			if read > 0 {
				if emitErr := acc.add(chunk[:read], stream, emit); emitErr != nil {
					return finish(emitErr)
				}
				remaining -= read
			}
			if err != nil {
				if errors.Is(err, io.EOF) {
					return finish(nil)
				}
				return finish(err)
			}
		}
	}
}

// readRaw decodes the unframed stream Docker returns for TTY containers, where
// stdout and stderr are already merged by the pty.
func readRaw(r io.Reader, maxLine int, emit lineFunc) error {
	acc := newLineAcc(maxLine)

	chunkPtr := chunkPool.Get().(*[]byte)
	defer chunkPool.Put(chunkPtr)
	chunk := *chunkPtr

	for {
		read, err := r.Read(chunk)
		if read > 0 {
			if emitErr := acc.add(chunk[:read], StreamStdout, emit); emitErr != nil {
				return emitErr
			}
		}
		if err != nil {
			if flushErr := acc.flush(StreamStdout, emit); flushErr != nil {
				return flushErr
			}
			if errors.Is(err, io.EOF) {
				return nil
			}
			return err
		}
	}
}
