package redis

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/go-redis/redis/v8/internal"
	"github.com/go-redis/redis/v8/internal/pool"
	"github.com/go-redis/redis/v8/internal/proto"
)

type Message struct {
	Channel      string
	Pattern      string
	Payload      string
	PayloadSlice []string
}

func (m *Message) String() string {
	if m.Pattern != "" {
		return fmt.Sprintf("Message<%s: %s>", m.Pattern, m.Payload)
	}
	return fmt.Sprintf("Message<%s: %s>", m.Channel, m.Payload)
}

// Subscription represents a subscribe/unsubscribe event.
type Subscription struct {
	Kind    string // "subscribe", "unsubscribe", "psubscribe", "punsubscribe"
	Channel string
	Count   int
}

func (s *Subscription) String() string {
	return fmt.Sprintf("%s: %s", s.Kind, s.Channel)
}

// Pong represents a pubsub pong.
type Pong struct {
	Payload string
}

func (p *Pong) String() string {
	if p.Payload != "" {
		return fmt.Sprintf("Pong<%s>", p.Payload)
	}
	return "Pong"
}

//------------------------------------------------------------------------------

type PubSub struct {
	opt *Options

	mu sync.Mutex
	cn *pool.Conn

	channels map[string]struct{}
	patterns map[string]struct{}

	itChan chan *Message
	err    error

	closed bool
}

func (c *PubSub) init() {
	c.channels = make(map[string]struct{})
	c.patterns = make(map[string]struct{})
}

func (c *PubSub) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return fmt.Sprintf("PubSub(%d channels, %d patterns)", len(c.channels), len(c.patterns))
}

func (c *PubSub) connWithLock(ctx context.Context) (*pool.Conn, error) {
	c.mu.Lock()
	cn, err := c._conn(ctx)
	c.mu.Unlock()
	return cn, err
}

func (c *PubSub) conn(ctx context.Context) (*pool.Conn, error) {
	c.mu.Lock()
	cn, err := c._conn(ctx)
	c.mu.Unlock()
	return cn, err
}

func (c *PubSub) _conn(ctx context.Context) (*pool.Conn, error) {
	if c.closed {
		return nil, errClosed
	}

	if c.cn != nil {
		return c.cn, nil
	}

	cn, err := c.opt.ConnPool.NewConn(ctx)
	if err != nil {
		return nil, err
	}

	err = c.initConn(ctx, cn)
	if err != nil {
		_ = c.opt.ConnPool.CloseConn(cn)
		return nil, err
	}

	c.cn = cn
	return cn, nil
}

func (c *PubSub) initConn(ctx context.Context, cn *pool.Conn) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if len(c.channels) > 0 {
		if err := c.subscribe(ctx, cn, "subscribe", mapKeys(c.channels)); err != nil {
			return err
		}
	}

	if len(c.patterns) > 0 {
		if err := c.subscribe(ctx, cn, "psubscribe", mapKeys(c.patterns)); err != nil {
			return err
		}
	}

	return nil
}

func (c *PubSub) closeConn(cn *pool.Conn) error {
	if c.cn == cn {
		c.cn = nil
	}
	return c.opt.ConnPool.CloseConn(cn)
}

func (c *PubSub) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()

	if c.closed {
		return nil
	}
	c.closed = true

	if c.cn != nil {
		_ = c.closeConn(c.cn)
	}

	return nil
}

func (c *PubSub) subscribe(ctx context.Context, cn *pool.Conn, cmd string, channels []string) error {
	err := cn.WithWriter(ctx, c.opt.WriteTimeout, func(wr *proto.Writer) error {
		return writeCmd(wr, cmd, channels)
	})
	if err != nil {
		return err
	}
	return nil
}

func (c *PubSub) Subscribe(ctx context.Context, channels ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	cn, err := c._conn(ctx)
	if err != nil {
		return err
	}

	err = c.subscribe(ctx, cn, "subscribe", channels)
	if err != nil {
		_ = c.closeConn(cn)
		return err
	}

	for _, channel := range channels {
		c.channels[channel] = struct{}{}
	}

	return nil
}

func (c *PubSub) Unsubscribe(ctx context.Context, channels ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	cn, err := c._conn(ctx)
	if err != nil {
		return err
	}

	err = c.subscribe(ctx, cn, "unsubscribe", channels)
	if err != nil {
		_ = c.closeConn(cn)
		return err
	}

	for _, channel := range channels {
		delete(c.channels, channel)
	}

	return nil
}

func (c *PubSub) PSubscribe(ctx context.Context, patterns ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	cn, err := c._conn(ctx)
	if err != nil {
		return err
	}

	err = c.subscribe(ctx, cn, "psubscribe", patterns)
	if err != nil {
		_ = c.closeConn(cn)
		return err
	}

	for _, pattern := range patterns {
		c.patterns[pattern] = struct{}{}
	}

	return nil
}

func (c *PubSub) PUnsubscribe(ctx context.Context, patterns ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	cn, err := c._conn(ctx)
	if err != nil {
		return err
	}

	err = c.subscribe(ctx, cn, "punsubscribe", patterns)
	if err != nil {
		_ = c.closeConn(cn)
		return err
	}

	for _, pattern := range patterns {
		delete(c.patterns, pattern)
	}

	return nil
}

func (c *PubSub) Ping(ctx context.Context, payload ...string) error {
	c.mu.Lock()
	defer c.mu.Unlock()

	cn, err := c._conn(ctx)
	if err != nil {
		return err
	}

	err = cn.WithWriter(ctx, c.opt.WriteTimeout, func(wr *proto.Writer) error {
		return writeCmd(wr, "ping", payload)
	})
	if err != nil {
		_ = c.closeConn(cn)
		return err
	}

	return nil
}

func (c *PubSub) Receive(ctx context.Context) (interface{}, error) {
	cn, err := c.conn(ctx)
	if err != nil {
		return nil, err
	}

	if ctx.Done() != nil {
		done := make(chan struct{})
		defer close(done)

		go func() {
			select {
			case <-ctx.Done():
				c.mu.Lock()
				if c.cn == cn {
					_ = cn.Conn().SetReadDeadline(time.Now())
				}
				c.mu.Unlock()
			case <-done:
			}
		}()
	}

	msg, err := c.readReply(cn)
	if err != nil {
		c.reconnect(ctx, err)
		return nil, err
	}

	return msg, nil
}

func (c *PubSub) readReply(cn *pool.Conn) (interface{}, error) {
	var first interface{}
	err := cn.WithReader(context.Background(), 0, func(rd *proto.Reader) error {
		v, err := rd.ReadReply()
		if err != nil {
			return err
		}
		first = v
		return nil
	})
	if err != nil {
		return nil, err
	}

	reply, ok := first.([]interface{})
	if !ok {
		return nil, fmt.Errorf("redis: unsupported pubsub reply: %#v", first)
	}

	switch name := reply[0].(string); name {
	case "subscribe", "unsubscribe", "psubscribe", "punsubscribe":
		return &Subscription{
			Kind:    name,
			Channel: reply[1].(string),
			Count:   int(reply[2].(int64)),
		}, nil
	case "message":
		return &Message{
			Channel: reply[1].(string),
			Payload: reply[2].(string),
		}, nil
	case "pmessage":
		return &Message{
			Pattern: reply[1].(string),
			Channel: reply[2].(string),
			Payload: reply[3].(string),
		}, nil
	case "pong":
		return &Pong{
			Payload: reply[1].(string),
		}, nil
	default:
		return nil, fmt.Errorf("redis: unsupported pubsub reply: %q", name)
	}
}

func (c *PubSub) reconnect(ctx context.Context, err error) {
	c.mu.Lock()
	if c.cn != nil {
		_ = c.closeConn(c.cn)
		_ = c.cn.Close()
	}
	c.mu.Unlock()
}

func (c *PubSub) ReceiveMessage(ctx context.Context) (*Message, error) {
	c.mu.Lock()
	c.initChan()
	c.mu.Unlock()

	if ctx.Done() != nil {
		done := make(chan struct{})
		defer close(done)

		go func() {
			select {
			case <-ctx.Done():
				c.mu.Lock()
				if c.cn != nil {
					_ = c.cn.Conn().SetReadDeadline(time.Now())
				}
				c.mu.Unlock()
			case <-done:
			}
		}()
	}

	select {
	case msg, ok := <-c.itChan:
		if !ok {
			return nil, c.err
		}
		return msg, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

func (c *PubSub) Channel() <-chan *Message {
	c.mu.Lock()
	c.initChan()
	c.mu.Unlock()
	return c.itChan
}

func (c *PubSub) ChannelSize(size int) <-chan *Message {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.itChan == nil {
		c.itChan = make(chan *Message, size)
		go c.channelLoop()
	}
	return c.itChan
}

func (c *PubSub) initChan() {
	if c.itChan != nil {
		return
	}
	c.itChan = make(chan *Message, 100)
	go c.channelLoop()
}

func (c *PubSub) channelLoop() {
	var err error
	for {
		var msg interface{}
		msg, err = c.Receive(context.TODO())
		if err != nil {
			break
		}

		switch msg := msg.(type) {
		case *Subscription:
			// ignore
		case *Message:
			select {
			case c.itChan <- msg:
			default:
				internal.Logger.Printf(c.getContext(), "redis: %s channel is full", c)
			}
		case *Pong:
			// ignore
		default:
			internal.Logger.Printf(c.getContext(), "redis: unknown message type: %T", msg)
		}
	}

	c.mu.Lock()
	if c.err == nil {
		c.err = err
		_ = c.closeConn(c.cn)
	}
	close(c.itChan)
	c.itChan = nil
	c.mu.Unlock()
}

func (c *PubSub) getContext() context.Context {
	if c.opt != nil && c.opt.Context != nil {
		return c.opt.Context
	}
	return context.Background()
}

func mapKeys(m map[string]struct{}) []string {
	s := make([]string, 0, len(m))
	for k := range m {
		s = append(s, k)
	}
	return s
}
