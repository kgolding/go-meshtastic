package meshtastic

import (
	"encoding/hex"
	"fmt"
	"strings"
	"time"

	pb "buf.build/gen/go/meshtastic/protobufs/protocolbuffers/go/meshtastic"
	"google.golang.org/protobuf/proto"
)

// Message is a mesh packet received from the radio, with its
// payload decoded where the port's message type is known.
type Message struct {
	// Packet is the raw MeshPacket, for fields not surfaced below.
	Packet *pb.MeshPacket

	From     uint32
	To       uint32
	Channel  uint32
	Received time.Time // rx_time from the radio, or local time if unset

	// Encrypted is true when the radio could not decrypt the
	// packet (no key for its channel); Port and Payload are then empty.
	Encrypted bool

	Port    pb.PortNum
	Payload []byte

	// Decoded is Payload parsed into the port's protobuf type
	// (e.g. *pb.Position, *pb.User, *pb.Telemetry). Nil for text
	// ports, unknown ports, or if parsing failed (see DecodeErr).
	Decoded   proto.Message
	DecodeErr error
}

func newMessage(pkt *pb.MeshPacket) *Message {
	m := &Message{
		Packet:   pkt,
		From:     pkt.GetFrom(),
		To:       pkt.GetTo(),
		Channel:  pkt.GetChannel(),
		Received: time.Now(),
	}
	if rx := pkt.GetRxTime(); rx != 0 {
		m.Received = time.Unix(int64(rx), 0)
	}

	d := pkt.GetDecoded()
	if d == nil {
		m.Encrypted = pkt.GetEncrypted() != nil
		return m
	}
	m.Port = d.GetPortnum()
	m.Payload = d.GetPayload()

	if newMsg, ok := payloadTypes[m.Port]; ok && len(m.Payload) > 0 {
		msg := newMsg()
		if err := proto.Unmarshal(m.Payload, msg); err != nil {
			m.DecodeErr = err
		} else {
			m.Decoded = msg
		}
	}
	return m
}

// IsText reports whether the payload is plain UTF-8 text.
func (m *Message) IsText() bool { return textPorts[m.Port] }

// Text returns the payload as a string for text ports, or "".
func (m *Message) Text() string {
	if m.IsText() {
		return string(m.Payload)
	}
	return ""
}

// PortName is the port's name without the "_APP" suffix,
// or "ENCRYPTED" for packets the radio could not decrypt.
func (m *Message) PortName() string {
	if m.Encrypted {
		return "ENCRYPTED"
	}
	return trimApp(m.Port)
}

// FromID is the sender in Meshtastic's "!xxxxxxxx" form.
func (m *Message) FromID() string { return fmt.Sprintf("!%08x", m.From) }

// String formats the message as a single log line.
func (m *Message) String() string {
	return fmt.Sprintf("%s %s [%s] %s",
		m.Received.Format("2006-01-02 15:04:05"), m.FromID(), m.PortName(), m.PayloadString())
}

// PayloadString renders the payload for display.
func (m *Message) PayloadString() string {
	switch {
	case m.Encrypted:
		return fmt.Sprintf("%d bytes (no key for this channel)", len(m.Packet.GetEncrypted()))
	case m.IsText():
		return string(m.Payload)
	case len(m.Payload) == 0:
		return "(empty)"
	case m.DecodeErr != nil:
		return fmt.Sprintf("<bad %s: %v> 0x%s", m.PortName(), m.DecodeErr, hex.EncodeToString(m.Payload))
	}
	switch v := m.Decoded.(type) {
	case nil:
		return "0x" + hex.EncodeToString(m.Payload)
	case *pb.Position:
		return formatPosition(v)
	case *pb.User:
		return formatUser(v)
	default:
		return textOpts.Format(v)
	}
}

var textPorts = map[pb.PortNum]bool{
	pb.PortNum_TEXT_MESSAGE_APP:     true,
	pb.PortNum_DETECTION_SENSOR_APP: true,
	pb.PortNum_ALERT_APP:            true,
	pb.PortNum_SERIAL_APP:           true,
	pb.PortNum_RANGE_TEST_APP:       true,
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
