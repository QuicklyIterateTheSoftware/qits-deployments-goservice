package pgservertest

import (
	"encoding/binary"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
)

// Proxy stands before a server, notes every statement that is sent to it, and can lose or hold one.
type Proxy struct {
	target string
	l      net.Listener

	mu         sync.Mutex
	statements []string
	on         func(statement string) What
}

// What becomes of a statement.
type What int

const (
	Pass     What = iota
	Lose          // the connection ends before the server has the statement
	PassLose      // the server runs it, and the connection ends instead of its answer
	Hold          // neither goes on nor ends
)

// NewProxy listens before the server at host and port.
func NewProxy(t testing.TB, target string) *Proxy {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	p := &Proxy{target: target, l: l}
	t.Cleanup(func() { l.Close() })
	go func() {
		for {
			c, err := l.Accept()
			if err != nil {
				return
			}
			go p.serve(c)
		}
	}()
	return p
}

// Address is where the proxy listens, whatever the environment.
func (p *Proxy) Address(string) (string, uint16) {
	return "127.0.0.1", uint16(p.l.Addr().(*net.TCPAddr).Port)
}

// On says what becomes of each statement from now on; nil passes all.
func (p *Proxy) On(on func(statement string) What) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.on = on
}

// Statements are those that came so far.
func (p *Proxy) Statements() []string {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]string(nil), p.statements...)
}

func (p *Proxy) serve(client net.Conn) {
	defer client.Close()
	server, err := net.Dial("tcp", p.target)
	if err != nil {
		return
	}
	defer server.Close()
	var mu sync.Mutex
	mute, ended := false, make(chan struct{})
	go func() {
		defer close(ended)
		defer client.Close()
		b := make([]byte, 32<<10)
		for {
			n, err := server.Read(b)
			mu.Lock()
			quiet := mute
			mu.Unlock()
			if n > 0 && quiet {
				return
			}
			if n > 0 {
				if _, werr := client.Write(b[:n]); werr != nil {
					return
				}
			}
			if err != nil {
				return
			}
		}
	}()
	const protocol3 = 3 << 16
	typed := false // the messages before the start of a session have no type byte
	for {
		head := make([]byte, 4, 5)
		if typed {
			head = head[:5]
		}
		if _, err := io.ReadFull(client, head); err != nil {
			return
		}
		body := make([]byte, binary.BigEndian.Uint32(head[len(head)-4:])-4)
		if _, err := io.ReadFull(client, body); err != nil {
			return
		}
		what := Pass
		if typed && head[0] == 'Q' {
			what = p.came(strings.TrimRight(string(body), "\x00"))
		}
		switch what {
		case Lose:
			return
		case Hold:
			_, _ = io.Copy(io.Discard, client)
			return
		case PassLose:
			mu.Lock()
			mute = true
			mu.Unlock()
		}
		if !typed && binary.BigEndian.Uint32(body)&0xffff0000 == protocol3 {
			typed = true
		}
		if _, err := server.Write(append(head, body...)); err != nil {
			return
		}
		if what == PassLose {
			<-ended
			return
		}
	}
}

func (p *Proxy) came(statement string) What {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.statements = append(p.statements, statement)
	if p.on == nil {
		return Pass
	}
	return p.on(statement)
}
