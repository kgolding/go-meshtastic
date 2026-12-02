package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"
	"unicode/utf8"

	"go.bug.st/serial"
	"google.golang.org/protobuf/encoding/protowire"
)

const (
	start1       = 0x94
	start2       = 0xC3
	maxFrameSize = 512
)

var debug bool

func dbg(format string, args ...any) {
	if debug {
		log.Printf("[debug] "+format, args...)
	}
}

// shutdownOnce ensures cleanup runs exactly once on exit.
var shutdownOnce sync.Once

func main() {
	flag.BoolVar(&debug, "v", false, "verbose: log raw frames, decoded fields and device console output")
	flag.Parse()

	// Setup shutdown context for graceful shutdown
	shutdownCtx, cancelShutdown := context.WithCancel(context.Background())

	if flag.NArg() != 1 {
		fmt.Fprintf(os.Stderr, "Usage: %s [-v] <serial-port>\n", os.Args[0])
		os.Exit(1)
	}

	device := flag.Arg(0)

	// Basic validation of serial port argument
	if device == "" {
		log.Fatalf("invalid serial port: empty string provided")
	}

	port, err := serial.Open(device, &serial.Mode{
		BaudRate: 115200,
		DataBits: 8,
		Parity:   serial.NoParity,
		StopBits: serial.OneStopBit,
	})
	if err != nil {
		log.Fatalf("failed to open serial port %q: %v", device, err)
	}

	defer func() {
		shutdownOnce.Do(func() {
			port.Close()
		})
	}()

	// Setup signal handler for graceful shutdown
	sigChan := make(chan os.Signal, 1)
	signal.Notify(sigChan, syscall.SIGINT, syscall.SIGTERM)

	go func() {
		<-sigChan
		log.Println("Received interrupt signal, shutting down...")
		cancelShutdown()
	}()

	log.Printf("Connected to %s", device)

	// Wake/resynchronise the Meshtastic serial API.
	if _, err := port.Write([]byte{
		start1, start1, start1, start1,
	}); err != nil {
		// On fatal errors during initialization, exit cleanly
		log.Fatalf("failed to write wake-up sequence: %v", err)
	}

	// Request device configuration and initialise
	// the stream of packets from the radio.
	// ToRadio.want_config_id = 12345 (field 3).
	configRequest := protowire.AppendTag(
		nil, 3, protowire.VarintType)
	configRequest = protowire.AppendVarint(
		configRequest, 12345)

	if err := writeFrame(port, configRequest); err != nil {
		// On fatal errors during initialization, exit cleanly
		log.Fatalf("failed to send config request: %v", err)
	}

	dbg("sent want_config_id: % x", configRequest)

	// Keep the serial API session alive: send
	// ToRadio.heartbeat (field 7, empty message).
	// NOTE: This goroutine will exit if shutdown is triggered.
	heartbeat := protowire.AppendTag(nil, 7, protowire.BytesType)
	heartbeat = protowire.AppendBytes(heartbeat, nil)

	go func() {
		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-shutdownCtx.Done():
				return
			case <-ticker.C:
				if err := writeFrame(port, heartbeat); err != nil {
					log.Printf("heartbeat error: %v", err)
					continue
				}
				dbg("sent heartbeat")
			}
		}
	}()

	log.Println("Listening for messages...")

	for {
		frame, err := readFrame(port)
		if err != nil {
			// Check if it's a shutdown signal vs. real error
			select {
			case <-shutdownCtx.Done():
				log.Printf("shutdown requested: %v", shutdownCtx.Err())
				return
			default:
				// Real read error - try to recover gracefully
				if ctxErr := shutdownCtx.Err(); ctxErr != nil {
					log.Printf("shutdown requested during read: %v", err)
					return
				}
				log.Printf("read error (recovering): %v", err)
				continue // Try to read the next frame
			}
		}
		dbg("frame %d bytes: %s", len(frame), hexPreview(frame, 64))

		if err := handleFromRadio(frame); err != nil {
			log.Printf("Decode error: %v", err)
		}
	}
}

// writeFrame sends a protobuf message using the
// Meshtastic serial framing protocol.
func writeFrame(w io.Writer, payload []byte) error {
	if len(payload) > maxFrameSize {
		return fmt.Errorf("frame too large")
	}

	frame := make([]byte, 4+len(payload))
	frame[0] = start1
	frame[1] = start2

	binary.BigEndian.PutUint16(
		frame[2:4], uint16(len(payload)))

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

// readFrame locates the framing header and reads
// one complete FromRadio protobuf message.
func readFrame(r io.Reader) ([]byte, error) {
	var b [1]byte
	var junk []byte // non-frame bytes (device debug console text)

	flushJunk := func() {
		if len(junk) > 0 {
			dbg("console: %q", strings.TrimRight(string(junk), "\r\n"))
			junk = junk[:0]
		}
	}

	for {
		// Find first magic byte.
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

		// Find second magic byte.
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return nil, err
		}
		if b[0] != start2 {
			junk = append(junk, start1, b[0])
			continue
		}
		flushJunk()

		var lengthBytes [2]byte
		if _, err := io.ReadFull(
			r, lengthBytes[:]); err != nil {
			return nil, err
		}

		length := int(binary.BigEndian.Uint16(
			lengthBytes[:]))

		if length == 0 || length > maxFrameSize {
			dbg("bad frame length %d, resyncing", length)
			continue
		}

		payload := make([]byte, length)
		if _, err := io.ReadFull(r, payload); err != nil {
			return nil, err
		}

		return payload, nil
	}
}

// findBytes extracts a length-delimited protobuf field.
func findBytes(
	data []byte, field protowire.Number,
) ([]byte, bool, error) {
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return nil, false, protowire.ParseError(n)
		}
		data = data[n:]

		if num == field && typ == protowire.BytesType {
			value, n := protowire.ConsumeBytes(data)
			if n < 0 {
				return nil, false, protowire.ParseError(n)
			}
			return value, true, nil
		}

		n = protowire.ConsumeFieldValue(num, typ, data)
		if n < 0 {
			return nil, false, protowire.ParseError(n)
		}
		data = data[n:]
	}
	return nil, false, nil
}

// findVarint extracts an integer protobuf field.
func findVarint(
	data []byte, field protowire.Number,
) (uint64, bool, error) {
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return 0, false, protowire.ParseError(n)
		}
		data = data[n:]

		if num == field && typ == protowire.VarintType {
			value, n := protowire.ConsumeVarint(data)
			if n < 0 {
				return 0, false, protowire.ParseError(n)
			}
			return value, true, nil
		}

		n = protowire.ConsumeFieldValue(num, typ, data)
		if n < 0 {
			return 0, false, protowire.ParseError(n)
		}
		data = data[n:]
	}
	return 0, false, nil
}

// findFixed32 extracts a 32-bit protobuf field.
func findFixed32(
	data []byte, field protowire.Number,
) (uint32, bool, error) {
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			return 0, false, protowire.ParseError(n)
		}
		data = data[n:]

		if num == field && typ == protowire.Fixed32Type {
			value, n := protowire.ConsumeFixed32(data)
			if n < 0 {
				return 0, false, protowire.ParseError(n)
			}
			return value, true, nil
		}

		n = protowire.ConsumeFieldValue(num, typ, data)
		if n < 0 {
			return 0, false, protowire.ParseError(n)
		}
		data = data[n:]
	}
	return 0, false, nil
}

// handleFromRadio decodes:
// FromRadio.packet -> MeshPacket.decoded -> Data
func handleFromRadio(frame []byte) error {
	if debug {
		dbg("FromRadio: %s", describeFields(frame, fromRadioFields))
	}

	// FromRadio.packet = field 2.
	packet, ok, err := findBytes(frame, 2)
	if err != nil || !ok {
		return err
	}

	if debug {
		dbg("  MeshPacket: %s", describeFields(packet, meshPacketFields))
		if _, enc, _ := findBytes(packet, 5); enc {
			dbg("  packet is ENCRYPTED (node could not decrypt: channel/key mismatch?)")
		}
	}

	// MeshPacket.from = fixed32 field 1.
	sender, _, err := findFixed32(packet, 1)
	if err != nil {
		return err
	}

	// MeshPacket.rx_time = fixed32 field 7 (Unix seconds,
	// set by the receiving node). Fall back to local time.
	received := time.Now()
	if rxTime, ok, _ := findFixed32(packet, 7); ok && rxTime != 0 {
		received = time.Unix(int64(rxTime), 0)
	}
	prefix := fmt.Sprintf("%s !%08x", received.Format("2006-01-02 15:04:05"), sender)

	// MeshPacket.decoded = field 4.
	decoded, ok, err := findBytes(packet, 4)
	if err != nil {
		return err
	}
	if !ok {
		// MeshPacket.encrypted = field 5.
		if enc, ok, _ := findBytes(packet, 5); ok {
			fmt.Printf("%s [ENCRYPTED] %d bytes (no key for this channel)\n", prefix, len(enc))
		}
		return nil
	}

	if debug {
		dbg("  Data: %s", describeFields(decoded, dataFields))
	}

	// Data.portnum = field 1 (absent means 0 / UNKNOWN).
	portnum, _, err := findVarint(decoded, 1)
	if err != nil {
		return err
	}
	dbg("  portnum %d (%s)", portnum, portName(portnum))

	// Data.payload = field 2.
	payload, _, err := findBytes(decoded, 2)
	if err != nil {
		return err
	}

	fmt.Printf("%s [%s] %s\n", prefix, portName(portnum), formatPayload(portnum, payload))
	return nil
}

// ---- debugging helpers ----

var fromRadioFields = map[protowire.Number]string{
	1: "id", 2: "packet", 3: "my_info", 4: "node_info", 5: "config",
	6: "log_record", 7: "config_complete_id", 8: "rebooted",
	9: "moduleConfig", 10: "channel", 11: "queueStatus",
	12: "xmodemPacket", 13: "metadata", 14: "mqttClientProxyMessage",
	15: "fileInfo", 16: "clientNotification", 17: "deviceuiConfig",
}

var meshPacketFields = map[protowire.Number]string{
	1: "from", 2: "to", 3: "channel", 4: "decoded", 5: "encrypted",
	6: "id", 7: "rx_time", 8: "rx_snr", 9: "hop_limit", 10: "want_ack",
	11: "priority", 12: "rx_rssi", 14: "via_mqtt", 15: "hop_start",
	16: "public_key", 17: "pki_encrypted",
}

var dataFields = map[protowire.Number]string{
	1: "portnum", 2: "payload", 3: "want_response", 4: "dest",
	5: "source", 6: "request_id", 7: "reply_id", 8: "emoji", 9: "bitfield",
}

var portNames = map[uint64]string{
	0: "UNKNOWN", 1: "TEXT_MESSAGE", 2: "REMOTE_HARDWARE", 3: "POSITION",
	4: "NODEINFO", 5: "ROUTING", 6: "ADMIN", 7: "TEXT_MESSAGE_COMPRESSED",
	8: "WAYPOINT", 9: "AUDIO", 10: "DETECTION_SENSOR", 11: "ALERT",
	12: "KEY_VERIFICATION", 32: "REPLY", 33: "IP_TUNNEL", 34: "PAXCOUNTER",
	35: "STORE_FORWARD_PLUSPLUS", 64: "SERIAL", 65: "STORE_FORWARD",
	66: "RANGE_TEST", 67: "TELEMETRY", 68: "ZPS", 69: "SIMULATOR",
	70: "TRACEROUTE", 71: "NEIGHBORINFO", 72: "ATAK_PLUGIN",
	73: "MAP_REPORT", 74: "POWERSTRESS", 76: "RETICULUM_TUNNEL",
	77: "CAYENNE", 256: "PRIVATE", 257: "ATAK_FORWARDER",
}

func portName(p uint64) string {
	if name, ok := portNames[p]; ok {
		return name
	}
	return fmt.Sprintf("PORT_%d", p)
}

// formatPayload renders a Data.payload according to its port.
func formatPayload(portnum uint64, payload []byte) string {
	switch portnum {
	case 1, 10, 11, 64, 66: // plain-text payloads
		return string(payload)
	case 3:
		return formatPosition(payload)
	case 4:
		return formatUser(payload)
	}
	if len(payload) == 0 {
		return "(empty)"
	}
	if s, ok := protoToString(payload, 0); ok {
		return s
	}
	return "0x" + hex.EncodeToString(payload)
}

// formatPosition decodes meshtastic.Position.
func formatPosition(b []byte) string {
	var parts []string
	lat, okLat, _ := findFixed32(b, 1) // sfixed32 latitude_i (1e-7 deg)
	lon, okLon, _ := findFixed32(b, 2) // sfixed32 longitude_i
	if okLat && okLon {
		parts = append(parts, fmt.Sprintf("lat=%.7f lon=%.7f",
			float64(int32(lat))/1e7, float64(int32(lon))/1e7))
	}
	if alt, ok, _ := findVarint(b, 3); ok {
		parts = append(parts, fmt.Sprintf("alt=%dm", int32(alt)))
	}
	if sats, ok, _ := findVarint(b, 19); ok {
		parts = append(parts, fmt.Sprintf("sats=%d", sats))
	}
	if len(parts) == 0 {
		s, _ := protoToString(b, 0)
		return s
	}
	return strings.Join(parts, " ")
}

// formatUser decodes meshtastic.User.
func formatUser(b []byte) string {
	id, _, _ := findBytes(b, 1)
	long, _, _ := findBytes(b, 2)
	short, _, _ := findBytes(b, 3)
	out := fmt.Sprintf("id=%s long=%q short=%q", id, long, short)
	if hw, ok, _ := findVarint(b, 5); ok {
		out += fmt.Sprintf(" hw_model=%d", hw)
	}
	return out
}

// protoToString generically decodes an unknown protobuf
// message as {field=value ...}, recursing into nested
// messages. fixed32 values are shown as floats (as used by
// Meshtastic telemetry) unless they only make sense as integers.
func protoToString(b []byte, depth int) (string, bool) {
	var parts []string
	for len(b) > 0 {
		num, typ, n := protowire.ConsumeTag(b)
		if n < 0 || num <= 0 {
			return "", false
		}
		b = b[n:]
		var val string
		switch typ {
		case protowire.VarintType:
			v, m := protowire.ConsumeVarint(b)
			n = m
			val = fmt.Sprintf("%d", int64(v))
		case protowire.Fixed32Type:
			v, m := protowire.ConsumeFixed32(b)
			n = m
			// Could be a float or an integer (e.g. a
			// timestamp); pick whichever looks sane.
			f := math.Float32frombits(v)
			if a := math.Abs(float64(f)); f == 0 || (a > 1e-4 && a < 1e7) {
				val = fmt.Sprintf("%g", f)
			} else {
				val = fmt.Sprintf("%d", v)
			}
		case protowire.Fixed64Type:
			v, m := protowire.ConsumeFixed64(b)
			n = m
			val = fmt.Sprintf("%d", v)
		case protowire.BytesType:
			v, m := protowire.ConsumeBytes(b)
			n = m
			if m >= 0 {
				val = formatBytesValue(v, depth)
			}
		default:
			return "", false
		}
		if n < 0 {
			return "", false
		}
		b = b[n:]
		parts = append(parts, fmt.Sprintf("%d=%s", num, val))
	}
	return "{" + strings.Join(parts, " ") + "}", true
}

func formatBytesValue(v []byte, depth int) string {
	if len(v) > 0 && isPrintable(v) {
		return strconv.Quote(string(v))
	}
	if depth < 5 && len(v) > 0 {
		if s, ok := protoToString(v, depth+1); ok {
			return s
		}
	}
	return "0x" + hex.EncodeToString(v)
}

func isPrintable(b []byte) bool {
	if !utf8.Valid(b) {
		return false
	}
	for _, r := range string(b) {
		if !unicode.IsPrint(r) && r != '\n' && r != '\t' {
			return false
		}
	}
	return true
}

// describeFields lists the top-level fields of a protobuf message.
func describeFields(data []byte, names map[protowire.Number]string) string {
	var parts []string
	for len(data) > 0 {
		num, typ, n := protowire.ConsumeTag(data)
		if n < 0 {
			parts = append(parts, fmt.Sprintf("<bad tag: %v>", protowire.ParseError(n)))
			break
		}
		data = data[n:]

		name := names[num]
		if name == "" {
			name = fmt.Sprintf("#%d", num)
		}

		var val string
		switch typ {
		case protowire.VarintType:
			v, m := protowire.ConsumeVarint(data)
			n = m
			val = fmt.Sprintf("%d", int64(v)) // show negative int32s (e.g. rx_rssi) correctly
		case protowire.Fixed32Type:
			v, m := protowire.ConsumeFixed32(data)
			n = m
			val = fmt.Sprintf("0x%08x", v)
		case protowire.Fixed64Type:
			v, m := protowire.ConsumeFixed64(data)
			n = m
			val = fmt.Sprintf("0x%016x", v)
		case protowire.BytesType:
			v, m := protowire.ConsumeBytes(data)
			n = m
			val = fmt.Sprintf("[%d bytes] %s", len(v), hexPreview(v, 24))
		default:
			n = protowire.ConsumeFieldValue(num, typ, data)
			val = fmt.Sprintf("<wire type %d>", typ)
		}
		if n < 0 {
			parts = append(parts, fmt.Sprintf("%s=<parse error: %v>", name, protowire.ParseError(n)))
			break
		}
		data = data[n:]
		parts = append(parts, name+"="+val)
	}
	return strings.Join(parts, " ")
}

func hexPreview(b []byte, max int) string {
	if len(b) <= max {
		return hex.EncodeToString(b)
	}
	return hex.EncodeToString(b[:max]) + "..."
}
