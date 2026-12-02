// Package meshtastic talks to a Meshtastic radio over its serial API
// and delivers received mesh messages to a callback.
package meshtastic

import (
	"context"
	"encoding/hex"
	"fmt"
	"io"
	"strings"
	"sync"
	"time"

	pb "buf.build/gen/go/meshtastic/protobufs/protocolbuffers/go/meshtastic"
	"go.bug.st/serial"
	"google.golang.org/protobuf/encoding/prototext"
	"google.golang.org/protobuf/proto"
)

// DefaultHeartbeatInterval is used when Options.HeartbeatInterval is zero.
const DefaultHeartbeatInterval = 60 * time.Second

// Options configures a Client. All fields are optional.
type Options struct {
	// OnMessage is called for every mesh packet received
	// (decoded or still encrypted). It runs on the reader
	// goroutine, so it should return promptly.
	OnMessage func(*Message)

	// OnFromRadio, if set, is called with every FromRadio
	// message (config, node info, packets, ...) before
	// OnMessage. Same goroutine rules as OnMessage.
	OnFromRadio func(*pb.FromRadio)

	// Debugf receives verbose diagnostics: raw frames,
	// decoded FromRadio messages and device console output.
	Debugf func(format string, args ...any)

	// HeartbeatInterval between keep-alive messages.
	HeartbeatInterval time.Duration

	// ConfigID sent in ToRadio.want_config_id. Defaults to 12345.
	ConfigID uint32
}

// Client is a connection to one Meshtastic radio.
type Client struct {
	rw   io.ReadWriteCloser
	opts Options

	writeMu   sync.Mutex
	closeOnce sync.Once
	closeErr  error
}

// Open opens a serial port at 115200 8N1 and wraps it in a Client.
func Open(device string, opts Options) (*Client, error) {
	port, err := serial.Open(device, &serial.Mode{
		BaudRate: 115200,
		DataBits: 8,
		Parity:   serial.NoParity,
		StopBits: serial.OneStopBit,
	})
	if err != nil {
		return nil, fmt.Errorf("open serial port %q: %w", device, err)
	}
	return New(port, opts), nil
}

// New wraps an existing stream (serial port, TCP connection, ...)
// that speaks the Meshtastic stream protocol.
func New(rw io.ReadWriteCloser, opts Options) *Client {
	if opts.HeartbeatInterval <= 0 {
		opts.HeartbeatInterval = DefaultHeartbeatInterval
	}
	if opts.ConfigID == 0 {
		opts.ConfigID = 12345
	}
	return &Client{rw: rw, opts: opts}
}

// Close closes the underlying connection. Safe to call more than once.
func (c *Client) Close() error {
	c.closeOnce.Do(func() { c.closeErr = c.rw.Close() })
	return c.closeErr
}

// Send writes a ToRadio message. Safe for concurrent use,
// including from inside a callback.
func (c *Client) Send(msg *pb.ToRadio) error {
	b, err := proto.Marshal(msg)
	if err != nil {
		return fmt.Errorf("marshal ToRadio: %w", err)
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	return writeFrame(c.rw, b)
}

// Run starts the session and reads messages until ctx is cancelled
// (returns nil) or the connection fails (returns the error).
// The connection is closed when Run returns.
func (c *Client) Run(ctx context.Context) error {
	defer c.Close()

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	// Unblock the reader when ctx ends.
	go func() {
		<-ctx.Done()
		c.Close()
	}()

	if err := c.start(); err != nil {
		return err
	}
	go c.heartbeat(ctx)

	for {
		frame, err := readFrame(c.rw, c.debugf)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return fmt.Errorf("read: %w", err)
		}
		c.debugf("frame %d bytes: %s", len(frame), hexPreview(frame, 64))
		if err := c.handleFrame(frame); err != nil {
			c.debugf("decode error: %v", err)
		}
	}
}

// start wakes the serial API and asks the radio to begin streaming.
func (c *Client) start() error {
	c.writeMu.Lock()
	_, err := c.rw.Write([]byte{start1, start1, start1, start1})
	c.writeMu.Unlock()
	if err != nil {
		return fmt.Errorf("write wake-up sequence: %w", err)
	}
	if err := c.Send(&pb.ToRadio{
		PayloadVariant: &pb.ToRadio_WantConfigId{WantConfigId: c.opts.ConfigID},
	}); err != nil {
		return fmt.Errorf("send config request: %w", err)
	}
	c.debugf("sent want_config_id %d", c.opts.ConfigID)
	return nil
}

func (c *Client) heartbeat(ctx context.Context) {
	msg := &pb.ToRadio{
		PayloadVariant: &pb.ToRadio_Heartbeat{Heartbeat: &pb.Heartbeat{}},
	}
	t := time.NewTicker(c.opts.HeartbeatInterval)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			if err := c.Send(msg); err != nil {
				if ctx.Err() == nil {
					c.debugf("heartbeat error: %v", err)
				}
				continue
			}
			c.debugf("sent heartbeat")
		}
	}
}

func (c *Client) handleFrame(frame []byte) error {
	var fr pb.FromRadio
	if err := proto.Unmarshal(frame, &fr); err != nil {
		return fmt.Errorf("unmarshal FromRadio: %w", err)
	}
	c.debugf("FromRadio: %s", textOpts.Format(&fr))

	if c.opts.OnFromRadio != nil {
		c.opts.OnFromRadio(&fr)
	}
	if pkt := fr.GetPacket(); pkt != nil && c.opts.OnMessage != nil {
		c.opts.OnMessage(newMessage(pkt))
	}
	return nil
}

func (c *Client) debugf(format string, args ...any) {
	if c.opts.Debugf != nil {
		c.opts.Debugf(format, args...)
	}
}

// textOpts renders messages on a single line.
var textOpts = prototext.MarshalOptions{EmitUnknown: true}

func hexPreview(b []byte, max int) string {
	if len(b) <= max {
		return hex.EncodeToString(b)
	}
	return hex.EncodeToString(b[:max]) + "..."
}

// trimApp strips the "_APP" suffix from a PortNum name.
func trimApp(p pb.PortNum) string {
	return strings.TrimSuffix(p.String(), "_APP")
}
