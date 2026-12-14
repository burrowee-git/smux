package smux

import (
	"bytes"
	"errors"
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/burrowee-git/smux/internal/oldpeer"
)

type mixedStream interface {
	io.ReadWriteCloser
	CloseWrite() error
}

type mixedSession struct {
	open   func() (mixedStream, error)
	accept func() (mixedStream, error)
	close  func() error
}

func newSide(t *testing.T, conn net.Conn, client bool, version int) mixedSession {
	t.Helper()
	config := DefaultConfig()
	config.Version = version
	start := Server
	if client {
		start = Client
	}
	sess, err := start(conn, config)
	if err != nil {
		t.Fatal(err)
	}
	return mixedSession{
		open:   func() (mixedStream, error) { return sess.OpenStream() },
		accept: func() (mixedStream, error) { return sess.AcceptStream() },
		close:  sess.Close,
	}
}

func oldSide(t *testing.T, conn net.Conn, client bool, version int) mixedSession {
	t.Helper()
	config := oldpeer.DefaultConfig()
	config.Version = version
	start := oldpeer.Server
	if client {
		start = oldpeer.Client
	}
	sess, err := start(conn, config)
	if err != nil {
		t.Fatal(err)
	}
	return mixedSession{
		open:   func() (mixedStream, error) { return sess.OpenStream() },
		accept: func() (mixedStream, error) { return sess.AcceptStream() },
		close:  sess.Close,
	}
}

func mixedPayload(seed byte, size int) []byte {
	b := make([]byte, size)
	for i := range b {
		b[i] = seed + byte(i*7)
	}
	return b
}

func readAllWithin(s mixedStream, d time.Duration) ([]byte, error) {
	type result struct {
		b   []byte
		err error
	}
	ch := make(chan result, 1)
	go func() {
		b, err := io.ReadAll(s)
		ch <- result{b, err}
	}()
	select {
	case r := <-ch:
		return r.b, r.err
	case <-time.After(d):
		return nil, errors.New("read timed out")
	}
}

func acceptorExchange(s mixedStream, request, reply []byte) error {
	got, err := readAllWithin(s, 20*time.Second)
	if err != nil {
		return err
	}
	if !bytes.Equal(got, request) {
		return errors.New("acceptor read a different request")
	}
	if _, err := s.Write(reply); err != nil {
		return errors.New("acceptor write: " + err.Error())
	}
	if err := s.Close(); err != nil {
		return errors.New("acceptor close: " + err.Error())
	}
	return nil
}

func openerExchange(s mixedStream, request, reply []byte) error {
	if _, err := s.Write(request); err != nil {
		return err
	}
	if err := s.CloseWrite(); err != nil {
		return err
	}
	got, err := readAllWithin(s, 20*time.Second)
	if err != nil {
		return err
	}
	if !bytes.Equal(got, reply) {
		return errors.New("opener read a different reply")
	}
	if err := s.Close(); err != nil && !errors.Is(err, io.ErrClosedPipe) {
		return errors.New("opener close: " + err.Error())
	}
	return nil
}

func runMixedStreams(t *testing.T, opener, acceptor mixedSession, streams, size int) {
	t.Helper()
	var wg sync.WaitGroup
	errs := make(chan error, 2*streams)
	for i := 0; i < streams; i++ {
		request := mixedPayload(byte(i), size)
		reply := mixedPayload(byte(i+101), size+i)
		wg.Add(2)
		go func() {
			defer wg.Done()
			s, err := acceptor.accept()
			if err == nil {
				err = acceptorExchange(s, request, reply)
			}
			errs <- err
		}()
		go func() {
			defer wg.Done()
			s, err := opener.open()
			if err == nil {
				err = openerExchange(s, request, reply)
			}
			errs <- err
		}()
		wg.Wait()
	}
	close(errs)
	for err := range errs {
		if err != nil {
			t.Error(err)
		}
	}
}

func TestMixedVersionWire(t *testing.T) {
	sides := []struct {
		name      string
		newClient bool
	}{
		{"new-client-old-server", true},
		{"old-client-new-server", false},
	}
	for _, version := range []int{1, 2} {
		for _, side := range sides {
			for _, newOpens := range []bool{true, false} {
				name := side.name + map[bool]string{true: "/new-opens", false: "/old-opens"}[newOpens]
				t.Run(name+map[int]string{1: "/v1", 2: "/v2"}[version], func(t *testing.T) {
					runMixedCase(t, version, side.newClient, newOpens)
				})
			}
		}
	}
}

func runMixedCase(t *testing.T, version int, newClient, newOpens bool) {
	a, b := net.Pipe()
	current := newSide(t, a, newClient, version)
	old := oldSide(t, b, !newClient, version)
	defer current.close()
	defer old.close()
	opener, acceptor := current, old
	if !newOpens {
		opener, acceptor = old, current
	}
	runMixedStreams(t, opener, acceptor, 3, 300*1024)
}
