// Package bustest is an in-process Redis pub/sub double for bus tests.
// It implements SUBSCRIBE, UNSUBSCRIBE, and PUBLISH.
package bustest

import (
	"bufio"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
)

// Server is a fake Redis listener.
type Server struct {
	ln    net.Listener
	mu    sync.Mutex
	conns map[*client]struct{}
	once  sync.Once
	wg    sync.WaitGroup
}

type client struct {
	conn net.Conn
	mu   sync.Mutex
	subs map[string]struct{}
}

// New listens on 127.0.0.1:0.
func New() (*Server, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	s := &Server{ln: ln, conns: make(map[*client]struct{})}
	s.wg.Add(1)
	go s.accept()
	return s, nil
}

// Addr returns the host:port a client dials.
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Close stops the listener and every connection.
func (s *Server) Close() {
	s.once.Do(func() { _ = s.ln.Close() })
	s.mu.Lock()
	conns := make([]*client, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	for _, c := range conns {
		_ = c.conn.Close()
	}
	s.wg.Wait()
}

func (s *Server) accept() {
	defer s.wg.Done()
	for {
		conn, err := s.ln.Accept()
		if err != nil {
			return
		}
		c := &client{conn: conn, subs: make(map[string]struct{})}
		s.mu.Lock()
		s.conns[c] = struct{}{}
		s.mu.Unlock()
		s.wg.Add(1)
		go func() {
			defer s.wg.Done()
			defer conn.Close()
			defer s.remove(c)
			s.serve(c)
		}()
	}
}

func (s *Server) remove(c *client) {
	s.mu.Lock()
	delete(s.conns, c)
	s.mu.Unlock()
}

func (s *Server) serve(c *client) {
	r := bufio.NewReaderSize(c.conn, 16<<10)
	for {
		args, err := readCommand(r)
		if err != nil {
			return
		}
		if len(args) == 0 {
			continue
		}
		switch string(args[0]) {
		case "SUBSCRIBE":
			s.each(c, args[1:], true)
		case "UNSUBSCRIBE":
			s.each(c, args[1:], false)
		case "PUBLISH":
			if len(args) != 3 {
				c.write([]byte("-ERR\r\n"))
				continue
			}
			n := s.publish(string(args[1]), args[2])
			var raw [24]byte
			reply := strconv.AppendInt(append(raw[:0], ':'), int64(n), 10)
			c.write(append(reply, '\r', '\n'))
		default:
			c.write([]byte("+OK\r\n"))
		}
	}
}

func (s *Server) each(c *client, channels [][]byte, sub bool) {
	for _, ch := range channels {
		channel := string(ch)
		c.mu.Lock()
		if sub {
			c.subs[channel] = struct{}{}
		} else {
			delete(c.subs, channel)
		}
		n := len(c.subs)
		c.mu.Unlock()
		kind := "unsubscribe"
		if sub {
			kind = "subscribe"
		}
		c.write(push(kind, channel, n))
	}
}

func (s *Server) publish(channel string, payload []byte) int {
	body := make([]byte, 0, 32+len(channel)+len(payload))
	body = append(body, "*3\r\n$7\r\nmessage\r\n$"...)
	body = strconv.AppendInt(body, int64(len(channel)), 10)
	body = append(body, '\r', '\n')
	body = append(body, channel...)
	body = append(body, '\r', '\n', '$')
	body = strconv.AppendInt(body, int64(len(payload)), 10)
	body = append(body, '\r', '\n')
	body = append(body, payload...)
	body = append(body, '\r', '\n')

	s.mu.Lock()
	targets := make([]*client, 0, 2)
	for c := range s.conns {
		c.mu.Lock()
		_, ok := c.subs[channel]
		c.mu.Unlock()
		if ok {
			targets = append(targets, c)
		}
	}
	s.mu.Unlock()
	for _, c := range targets {
		c.write(body)
	}
	return len(targets)
}

func push(kind, channel string, n int) []byte {
	buf := make([]byte, 0, 48+len(channel))
	buf = append(buf, '*', '3', '\r', '\n', '$')
	buf = strconv.AppendInt(buf, int64(len(kind)), 10)
	buf = append(buf, '\r', '\n')
	buf = append(buf, kind...)
	buf = append(buf, '\r', '\n', '$')
	buf = strconv.AppendInt(buf, int64(len(channel)), 10)
	buf = append(buf, '\r', '\n')
	buf = append(buf, channel...)
	buf = append(buf, '\r', '\n', ':')
	buf = strconv.AppendInt(buf, int64(n), 10)
	buf = append(buf, '\r', '\n')
	return buf
}

func (c *client) write(data []byte) {
	c.mu.Lock()
	_, _ = c.conn.Write(data)
	c.mu.Unlock()
}

func readCommand(r *bufio.Reader) ([][]byte, error) {
	prefix, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	if prefix != '*' {
		return nil, errors.New("bustest: expected array")
	}
	n, err := readInt(r)
	if err != nil || n < 0 {
		return nil, errors.New("bustest: bad array length")
	}
	args := make([][]byte, n)
	for i := 0; i < n; i++ {
		if b, err := r.ReadByte(); err != nil || b != '$' {
			return nil, errors.New("bustest: expected bulk string")
		}
		size, err := readInt(r)
		if err != nil || size < 0 {
			return nil, errors.New("bustest: bad bulk length")
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args[i] = buf[:size]
	}
	return args, nil
}

func readInt(r *bufio.Reader) (int, error) {
	line, err := r.ReadSlice('\n')
	if err != nil {
		return 0, err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return 0, errors.New("bustest: bad line ending")
	}
	return strconv.Atoi(string(line[:len(line)-2]))
}
