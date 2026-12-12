// Package bustest provides an in-process Redis pub/sub double for bus tests. It
// implements only PUBLISH, SUBSCRIBE, UNSUBSCRIBE, and PING.
package bustest

import (
	"bufio"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strconv"
	"sync"
)

// Server is a fake Redis listener. It is safe for concurrent publishers and
// subscribers.
type Server struct {
	ln      net.Listener
	mu      sync.Mutex
	clients map[*client]struct{}
	subs    map[*client]struct{}
	done    chan struct{}
	wg      sync.WaitGroup
}

type client struct {
	conn net.Conn
	mu   sync.Mutex
	subs map[string]struct{}
}

// New starts a fake Redis on 127.0.0.1:0.
func New() (*Server, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, err
	}
	s := &Server{
		ln:      ln,
		clients: make(map[*client]struct{}),
		subs:    make(map[*client]struct{}),
		done:    make(chan struct{}),
	}
	s.wg.Add(1)
	go s.accept()
	return s, nil
}

// Addr returns the host:port a client dials.
func (s *Server) Addr() string { return s.ln.Addr().String() }

// Close stops the listener and every open connection.
func (s *Server) Close() {
	select {
	case <-s.done:
		return
	default:
		close(s.done)
	}
	_ = s.ln.Close()
	s.mu.Lock()
	clients := make([]*client, 0, len(s.clients))
	for c := range s.clients {
		clients = append(clients, c)
	}
	s.mu.Unlock()
	for _, c := range clients {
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
		s.clients[c] = struct{}{}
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
	delete(s.subs, c)
	delete(s.clients, c)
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
		switch upper(args[0]) {
		case "SUBSCRIBE":
			s.subscribe(c, args[1:])
		case "UNSUBSCRIBE":
			s.unsubscribe(c, args[1:])
		case "PUBLISH":
			if len(args) != 3 {
				c.write([]byte("-ERR wrong number of arguments\r\n"))
				continue
			}
			n := s.publish(args[1], []byte(args[2]))
			c.write([]byte(":" + strconv.Itoa(n) + "\r\n"))
		case "PING":
			c.write([]byte("+PONG\r\n"))
		default:
			c.write([]byte("+OK\r\n"))
		}
	}
}

func (s *Server) subscribe(c *client, channels []string) {
	if len(channels) == 0 {
		return
	}
	s.mu.Lock()
	s.subs[c] = struct{}{}
	s.mu.Unlock()
	for _, channel := range channels {
		c.mu.Lock()
		c.subs[channel] = struct{}{}
		count := len(c.subs)
		c.mu.Unlock()
		c.write([]byte("*3\r\n$9\r\nsubscribe\r\n$" + strconv.Itoa(len(channel)) + "\r\n" + channel + "\r\n:" + strconv.Itoa(count) + "\r\n"))
	}
}

func (s *Server) unsubscribe(c *client, channels []string) {
	c.mu.Lock()
	if len(channels) == 0 {
		for channel := range c.subs {
			delete(c.subs, channel)
		}
	} else {
		for _, channel := range channels {
			delete(c.subs, channel)
		}
	}
	count := len(c.subs)
	c.mu.Unlock()
	if len(channels) == 0 {
		s.mu.Lock()
		delete(s.subs, c)
		s.mu.Unlock()
		return
	}
	for _, channel := range channels {
		c.write([]byte("*3\r\n$11\r\nunsubscribe\r\n$" + strconv.Itoa(len(channel)) + "\r\n" + channel + "\r\n:" + strconv.Itoa(count) + "\r\n"))
	}
}

func (s *Server) publish(channel string, payload []byte) int {
	s.mu.Lock()
	clients := make([]*client, 0, len(s.subs))
	for c := range s.subs {
		c.mu.Lock()
		_, ok := c.subs[channel]
		c.mu.Unlock()
		if ok {
			clients = append(clients, c)
		}
	}
	s.mu.Unlock()

	message := make([]byte, 0, 64+len(channel)+len(payload))
	message = append(message, "*3\r\n$7\r\nmessage\r\n$"...)
	message = strconv.AppendInt(message, int64(len(channel)), 10)
	message = append(message, '\r', '\n')
	message = append(message, channel...)
	message = append(message, '\r', '\n', '$')
	message = strconv.AppendInt(message, int64(len(payload)), 10)
	message = append(message, '\r', '\n')
	message = append(message, payload...)
	message = append(message, '\r', '\n')
	for _, c := range clients {
		c.write(message)
	}
	return len(clients)
}

func (c *client) write(data []byte) {
	c.mu.Lock()
	defer c.mu.Unlock()
	_, _ = c.conn.Write(data)
}

func readCommand(r *bufio.Reader) ([]string, error) {
	prefix, err := r.ReadByte()
	if err != nil {
		return nil, err
	}
	if prefix != '*' {
		return nil, errors.New("bustest: expected array")
	}
	line, err := readLine(r)
	if err != nil {
		return nil, err
	}
	n, err := strconv.Atoi(string(line))
	if err != nil || n < 0 {
		return nil, errors.New("bustest: bad array length")
	}
	args := make([]string, 0, n)
	for i := 0; i < n; i++ {
		if b, err := r.ReadByte(); err != nil || b != '$' {
			return nil, errors.New("bustest: expected bulk string")
		}
		line, err := readLine(r)
		if err != nil {
			return nil, err
		}
		size, err := strconv.Atoi(string(line))
		if err != nil || size < 0 {
			return nil, errors.New("bustest: bad bulk length")
		}
		buf := make([]byte, size+2)
		if _, err := io.ReadFull(r, buf); err != nil {
			return nil, err
		}
		args = append(args, string(buf[:size]))
	}
	return args, nil
}

func readLine(r *bufio.Reader) ([]byte, error) {
	line, err := r.ReadSlice('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return nil, errors.New("bustest: bad line ending")
	}
	return line[:len(line)-2], nil
}

// EncodeFrame is a tiny helper for tests that need to publish a raw frame.
func EncodeFrame(op byte, origin uint16, eventID uint32, room string, payload []byte) []byte {
	out := make([]byte, 10+len(room)+len(payload))
	out[0] = 1
	out[1] = op
	binary.BigEndian.PutUint16(out[2:], origin)
	binary.BigEndian.PutUint32(out[4:], eventID)
	binary.BigEndian.PutUint16(out[8:], uint16(len(room)))
	copy(out[10:], room)
	copy(out[10+len(room):], payload)
	return out
}

func upper(value string) string {
	out := []byte(value)
	for i, b := range out {
		if b >= 'a' && b <= 'z' {
			out[i] = b - ('a' - 'A')
		}
	}
	return string(out)
}
