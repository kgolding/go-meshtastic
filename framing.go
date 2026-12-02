package meshtastic

import (
	"encoding/binary"
	"fmt"
	"io"
	"strings"
)

// Meshtastic stream protocol: 0x94 0xC3, big-endian uint16 length, protobuf.
const (
	start1       = 0x94
	start2       = 0xC3
	maxFrameSize = 512
)

// writeFrame sends one framed protobuf payload.
func writeFrame(w io.Writer, payload []byte) error {
	if len(payload) > maxFrameSize {
		return fmt.Errorf("frame too large: %d bytes", len(payload))
	}

	frame := make([]byte, 4+len(payload))
	frame[0] = start1
	frame[1] = start2
	binary.BigEndian.PutUint16(frame[2:4], uint16(len(payload)))
	copy(frame[4:], payload)

	for len(frame) > 0 {
		n, err := w.Write(frame)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		frame = frame[n:]
	}
	return nil
}

// readFrame locates the framing header and returns one FromRadio
// payload. Bytes outside frames (the device's debug console) are
// passed to debugf line by line.
func readFrame(r io.Reader, debugf func(string, ...any)) ([]byte, error) {
	var b [1]byte
	var junk []byte

	flushJunk := func() {
		if len(junk) > 0 {
			debugf("console: %q", strings.TrimRight(string(junk), "\r\n"))
			junk = junk[:0]
		}
	}

	for {
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return nil, err
		}
		if b[0] != start1 {
			junk = append(junk, b[0])
			if b[0] == '\n' || len(junk) > 256 {
				flushJunk()
			}
			continue
		}

		if _, err := io.ReadFull(r, b[:]); err != nil {
			return nil, err
		}
		if b[0] != start2 {
			junk = append(junk, start1, b[0])
			continue
		}
		flushJunk()

		var lengthBytes [2]byte
		if _, err := io.ReadFull(r, lengthBytes[:]); err != nil {
			return nil, err
		}
		length := int(binary.BigEndian.Uint16(lengthBytes[:]))
		if length == 0 || length > maxFrameSize {
			debugf("bad frame length %d, resyncing", length)
			continue
		}

		payload := make([]byte, length)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, err
		}
		return payload, nil
	}
}
