package meshtastic

import (
	"fmt"
	"math/rand/v2"
	"strconv"
	"strings"

	pb "buf.build/gen/go/meshtastic/protobufs/protocolbuffers/go/meshtastic"
)

// BroadcastAddr is the destination node number for messages to everyone on a channel.
const BroadcastAddr uint32 = 0xffffffff

// MaxTextLen is the largest text payload, in bytes, that fits in one packet.
const MaxTextLen = int(pb.Constants_DATA_PAYLOAD_LEN)

// SendChannelText broadcasts a text message to everyone on the channel
// with the given index (0 is the primary channel). It returns the packet ID.
func (c *Client) SendChannelText(channel uint32, text string) (uint32, error) {
	return c.sendText(BroadcastAddr, channel, text, false)
}

// SendDirectText sends a text message to one node and asks it to
// acknowledge receipt. It returns the packet ID; the acknowledgement
// arrives as a ROUTING message whose Data.request_id equals that ID.
//
// The radio encrypts it with the recipient's public key when it knows it
// (firmware 2.5+); otherwise it is sent on the primary channel.
func (c *Client) SendDirectText(to uint32, text string) (uint32, error) {
	if to == BroadcastAddr {
		return 0, fmt.Errorf("direct message needs a node number, not the broadcast address")
	}
	return c.sendText(to, 0, text, true)
}

func (c *Client) sendText(to, channel uint32, text string, wantAck bool) (uint32, error) {
	if text == "" {
		return 0, fmt.Errorf("empty text message")
	}
	if len(text) > MaxTextLen {
		return 0, fmt.Errorf("text message is %d bytes, maximum is %d", len(text), MaxTextLen)
	}

	id := newPacketID()
	err := c.Send(&pb.ToRadio{
		PayloadVariant: &pb.ToRadio_Packet{Packet: &pb.MeshPacket{
			Id:      id,
			To:      to,
			Channel: channel,
			WantAck: wantAck,
			PayloadVariant: &pb.MeshPacket_Decoded{Decoded: &pb.Data{
				Portnum: pb.PortNum_TEXT_MESSAGE_APP,
				Payload: []byte(text),
			}},
		}},
	})
	if err != nil {
		return 0, err
	}
	return id, nil
}

// newPacketID returns a random non-zero packet ID.
func newPacketID() uint32 {
	for {
		if id := rand.Uint32(); id != 0 {
			return id
		}
	}
}

// ParseNodeID parses a node ID in "!xxxxxxxx" form (as given by
// Message.FromID), or a plain hex or decimal node number.
func ParseNodeID(s string) (uint32, error) {
	t := strings.TrimSpace(s)
	base := 0 // accept 0x..., decimal
	if strings.HasPrefix(t, "!") {
		t, base = t[1:], 16
	}
	n, err := strconv.ParseUint(t, base, 32)
	if err != nil {
		return 0, fmt.Errorf("invalid node ID %q", s)
	}
	return uint32(n), nil
}
