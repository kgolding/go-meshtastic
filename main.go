package main

import (
	"context"
	"encoding/binary"
	"encoding/hex"
	"flag"
	"fmt"
	"io"
	"log"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	pb "buf.build/gen/go/meshtastic/protobufs/protocolbuffers/go/meshtastic"
	"go.bug.st/serial"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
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
	if err := sendToRadio(port, &pb.ToRadio{
		PayloadVariant: &pb.ToRadio_WantConfigId{WantConfigId: 12345},
	}); err != nil {
		// On fatal errors during initialization, exit cleanly
		log.Fatalf("failed to send config request: %v", err)
	}
	dbg("sent want_config_id")

	// Keep the serial API session alive with a periodic heartbeat.
	// NOTE: This goroutine will exit if shutdown is triggered.
	heartbeat := &pb.ToRadio{
		PayloadVariant: &pb.ToRadio_Heartbeat{Heartbeat: &pb.Heartbeat{}},
	}

	go func() {
		ticker := time.NewTicker(60 * time.Second)
		defer ticker.Stop()
		for {
			select {
			case <-shutdownCtx.Done():
				return
			case <-ticker.C:
				if err := sendToRadio(port, heartbeat); err != nil {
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

// sendToRadio marshals a ToRadio message and writes it as one frame.
func sendToRadio(w io.Writer, msg *pb.ToRadio) error {
	b, err := proto.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal ToRadio: %w", err)
	}
	return writeFrame(w, b)
}

// handleFromRadio decodes:
// FromRadio.packet -> MeshPacket.decoded -> Data
func handleFromRadio(frame []byte) error {
	var msg pb.FromRadio
	if err := proto.Unmarshal(frame, &msg); err != nil {
		return fmt.Errorf("unmarshal FromRadio: %w", err)
	}
	dbg("FromRadio: %s", textOpts.Format(&msg))

	packet := msg.GetPacket()
	if packet == nil {
		return nil
	}

	// rx_time is set by the receiving node; fall back to local time.
	received := time.Now()
	if rx := packet.GetRxTime(); rx != 0 {
		received = time.Unix(int64(rx), 0)
	}
	prefix := fmt.Sprintf("%s !%08x", received.Format("2006-01-02 15:04:05"), packet.GetFrom())

	decoded := packet.GetDecoded()
	if decoded == nil {
		if enc := packet.GetEncrypted(); enc != nil {
			dbg("  packet is ENCRYPTED (node could not decrypt: channel/key mismatch?)")
			fmt.Printf("%s [ENCRYPTED] %d bytes (no key for this channel)\n", prefix, len(enc))
		}
		return nil
	}

	port := decoded.GetPortnum()
	fmt.Printf("%s [%s] %s\n", prefix, portName(port), formatPayload(port, decoded.GetPayload()))
	return nil
}

// textOpts renders messages on a single line for logs/output.
var textOpts = prototext.MarshalOptions{EmitUnknown: true}

// portName gives the PortNum name without the "_APP" suffix.
func portName(p pb.PortNum) string {
	return strings.TrimSuffix(p.String(), "_APP")
}

// payloadTypes maps ports to the protobuf message carried in Data.payload.
var payloadTypes = map[pb.PortNum]func() proto.Message{
	pb.PortNum_REMOTE_HARDWARE_APP:        func() proto.Message { return &pb.HardwareMessage{} },
	pb.PortNum_POSITION_APP:               func() proto.Message { return &pb.Position{} },
	pb.PortNum_NODEINFO_APP:               func() proto.Message { return &pb.User{} },
	pb.PortNum_ROUTING_APP:                func() proto.Message { return &pb.Routing{} },
	pb.PortNum_ADMIN_APP:                  func() proto.Message { return &pb.AdminMessage{} },
	pb.PortNum_WAYPOINT_APP:               func() proto.Message { return &pb.Waypoint{} },
	pb.PortNum_KEY_VERIFICATION_APP:       func() proto.Message { return &pb.KeyVerification{} },
	pb.PortNum_PAXCOUNTER_APP:             func() proto.Message { return &pb.Paxcount{} },
	pb.PortNum_STORE_FORWARD_PLUSPLUS_APP: func() proto.Message { return &pb.StoreForwardPlusPlus{} },
	pb.PortNum_STORE_FORWARD_APP:          func() proto.Message { return &pb.StoreAndForward{} },
	pb.PortNum_TELEMETRY_APP:              func() proto.Message { return &pb.Telemetry{} },
	pb.PortNum_TRACEROUTE_APP:             func() proto.Message { return &pb.RouteDiscovery{} },
	pb.PortNum_NEIGHBORINFO_APP:           func() proto.Message { return &pb.NeighborInfo{} },
	pb.PortNum_MAP_REPORT_APP:             func() proto.Message { return &pb.MapReport{} },
}

// formatPayload renders a Data.payload according to its port.
func formatPayload(port pb.PortNum, payload []byte) string {
	switch port {
	case pb.PortNum_TEXT_MESSAGE_APP, pb.PortNum_DETECTION_SENSOR_APP,
		pb.PortNum_ALERT_APP, pb.PortNum_SERIAL_APP, pb.PortNum_RANGE_TEST_APP:
		return string(payload)
	}
	if len(payload) == 0 {
		return "(empty)"
	}
	newMsg, ok := payloadTypes[port]
	if !ok {
		return "0x" + hex.EncodeToString(payload)
	}
	msg := newMsg()
	if err := proto.Unmarshal(payload, msg); err != nil {
		return fmt.Sprintf("<bad %s: %v> 0x%s", portName(port), err, hex.EncodeToString(payload))
	}
	switch m := msg.(type) {
	case *pb.Position:
		return formatPosition(m)
	case *pb.User:
		return formatUser(m)
	}
	return textOpts.Format(msg)
}

func formatPosition(p *pb.Position) string {
	var parts []string
	if p.LatitudeI != nil && p.LongitudeI != nil {
		parts = append(parts, fmt.Sprintf("lat=%.7f lon=%.7f",
			float64(p.GetLatitudeI())/1e7, float64(p.GetLongitudeI())/1e7))
	}
	if p.Altitude != nil {
		parts = append(parts, fmt.Sprintf("alt=%dm", p.GetAltitude()))
	}
	if s := p.GetSatsInView(); s != 0 {
		parts = append(parts, fmt.Sprintf("sats=%d", s))
	}
	if len(parts) == 0 {
		return textOpts.Format(p)
	}
	return strings.Join(parts, " ")
}

func formatUser(u *pb.User) string {
	return fmt.Sprintf("id=%s long=%q short=%q hw_model=%s",
		u.GetId(), u.GetLongName(), u.GetShortName(), u.GetHwModel())
}

func hexPreview(b []byte, max int) string {
	if len(b) <= max {
		return hex.EncodeToString(b)
	}
	return hex.EncodeToString(b[:max]) + "..."
}
