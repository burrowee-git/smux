package smux

import (
	"errors"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

const (
	blackholeCloseDelay = 2 * time.Second
	blackholeBound      = blackholeCloseDelay / 4
)

type blackholeConn struct {
	net.Conn
	blackholed atomic.Bool
	dead       chan struct{}
	closeOnce  sync.Once
}

func newBlackholeConn(conn net.Conn) *blackholeConn {
	return &blackholeConn{Conn: conn, dead: make(chan struct{})}
}

func (c *blackholeConn) Write(b []byte) (int, error) {
	if !c.blackholed.Load() {
		return c.Conn.Write(b)
	}
	<-c.dead
	return 0, io.ErrClosedPipe
}

func (c *blackholeConn) Close() error {
	c.closeOnce.Do(func() {
		time.Sleep(blackholeCloseDelay)
		close(c.dead)
		c.Conn.Close()
	})
	return nil
}

type streamResult struct {
	err error
	at  time.Time
}

func runStreamOp(op func() error) chan streamResult {
	ch := make(chan streamResult, 1)
	go func() {
		err := op()
		ch <- streamResult{err: err, at: time.Now()}
	}()
	return ch
}

func blackholedSession(t *testing.T, version int) (*Session, *blackholeConn, *Stream) {
	t.Helper()
	config := DefaultConfig()
	config.Version = version
	config.KeepAliveDisabled = true
	left, right := net.Pipe()
	conn := newBlackholeConn(left)
	client, err := Client(conn, config)
	if err != nil {
		t.Fatal(err)
	}
	server, err := Server(right, config)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { server.Close() })
	stream, err := client.OpenStream()
	if err != nil {
		t.Fatal(err)
	}
	if _, err := server.AcceptStream(); err != nil {
		t.Fatal(err)
	}
	conn.blackholed.Store(true)
	return client, conn, stream
}

func awaitStreamOp(t *testing.T, name string, ch chan streamResult, start time.Time) {
	t.Helper()
	select {
	case r := <-ch:
		if elapsed := r.at.Sub(start); elapsed > blackholeBound {
			t.Fatalf("%s returned %v after Session.Close began, bound %v", name, elapsed, blackholeBound)
		}
		if !errors.Is(r.err, io.ErrClosedPipe) {
			t.Fatalf("%s returned %v, want %v", name, r.err, io.ErrClosedPipe)
		}
	case <-time.After(blackholeCloseDelay + time.Second):
		t.Fatalf("%s still blocked %v after Session.Close began", name, blackholeCloseDelay+time.Second)
	}
}

func TestSessionCloseOnBlackholedConnReleasesStreamsPromptly(t *testing.T) {
	for _, version := range []int{1, 2} {
		t.Run(map[int]string{1: "v1", 2: "v2"}[version], func(t *testing.T) {
			client, _, stream := blackholedSession(t, version)
			reads := runStreamOp(func() error {
				_, err := stream.Read(make([]byte, 16))
				return err
			})
			writes := runStreamOp(func() error {
				_, err := stream.Write([]byte("lost"))
				return err
			})
			time.Sleep(50 * time.Millisecond)
			start := time.Now()
			closed := runStreamOp(client.Close)
			<-client.CloseChan()
			awaitStreamOp(t, "parked Read", reads, start)
			awaitStreamOp(t, "parked Write", writes, start)
			awaitStreamOp(t, "stream Close", runStreamOp(stream.Close), start)
			<-closed
		})
	}
}
