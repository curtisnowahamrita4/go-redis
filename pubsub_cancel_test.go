package redis_test

import (
	"context"
	"errors"
	"net"
	"sync"
	"time"

	. "github.com/onsi/ginkgo"
	. "github.com/onsi/gomega"

	"github.com/go-redis/redis/v8"
)

type hangConn struct {
	net.Conn
	mu         sync.Mutex
	hang       bool
	deadlineCh chan struct{}
}

func (c *hangConn) Read(b []byte) (n int, err error) {
	c.mu.Lock()
	hang := c.hang
	deadlineCh := c.deadlineCh
	c.mu.Unlock()

	if hang {
		select {
		case <-deadlineCh:
			return 0, errors.New("i/o timeout")
		}
	}

	return c.Conn.Read(b)
}

func (c *hangConn) SetReadDeadline(t time.Time) error {
	c.mu.Lock()
	hang := c.hang
	if hang {
		close(c.deadlineCh)
		c.deadlineCh = make(chan struct{})
	}
	c.mu.Unlock()
	return c.Conn.SetReadDeadline(t)
}

var _ = Describe("PubSub Context Cancellation", func() {
	var client *redis.Client

	AfterEach(func() {
		if client != nil {
			_ = client.Close()
		}
	})

	It("should respect context cancellation during network hang", func() {
		opt := redisOptions()
		var mockConn *hangConn
		opt.Dialer = func(ctx context.Context, network, addr string) (net.Conn, error) {
			netConn, err := net.Dial(network, addr)
			if err != nil {
				return nil, err
			}
			mockConn = &hangConn{
				Conn:       netConn,
				deadlineCh: make(chan struct{}),
			}
			return mockConn, nil
		}

		client = redis.NewClient(opt)

		ctx := context.Background()
		pubsub := client.Subscribe(ctx, "mychannel")
		defer pubsub.Close()

		// Wait for subscription to be active
		_, err := pubsub.Receive(ctx)
		Expect(err).NotTo(HaveOccurred())

		// Enable hang
		mockConn.mu.Lock()
		mockConn.hang = true
		mockConn.mu.Unlock()

		// Call ReceiveMessage with a cancelled context
		cancelCtx, cancel := context.WithCancel(context.Background())
		go func() {
			time.Sleep(50 * time.Millisecond)
			cancel()
		}()

		start := time.Now()
		_, err = pubsub.ReceiveMessage(cancelCtx)
		Expect(err).To(Equal(context.Canceled))
		Expect(time.Since(start)).To(BeNumerically("<", 150*time.Millisecond))
	})
})
