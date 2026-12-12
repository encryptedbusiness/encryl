package bus

import (
	"bufio"
	"bytes"
	"errors"
	"io"
	"strconv"
)

func appendCommand(dst []byte, args ...string) []byte {
	dst = append(dst, '*')
	dst = strconv.AppendInt(dst, int64(len(args)), 10)
	dst = append(dst, '\r', '\n')
	for _, arg := range args {
		dst = appendBulk(dst, arg)
	}
	return dst
}

func appendBulk(dst []byte, value string) []byte {
	dst = append(dst, '$')
	dst = strconv.AppendInt(dst, int64(len(value)), 10)
	dst = append(dst, '\r', '\n')
	dst = append(dst, value...)
	return append(dst, '\r', '\n')
}

// appendPublish appends one PUBLISH whose body is the encoded frame.
func appendPublish(dst []byte, f Frame) ([]byte, error) {
	frameLen := headerLen + len(f.Room) + len(f.Payload)
	if len(f.Room) > 0xffff || frameLen > maxFrameBytes {
		return dst, ErrFrameTooLarge
	}
	start := len(dst)
	dst = append(dst, '*', '3', '\r', '\n')
	dst = appendBulk(dst, "PUBLISH")
	dst = appendBulk(dst, f.Room)
	dst = append(dst, '$')
	dst = strconv.AppendInt(dst, int64(frameLen), 10)
	dst = append(dst, '\r', '\n')
	dst, err := AppendFrame(dst, f)
	if err != nil {
		return dst[:start], err
	}
	return append(dst, '\r', '\n'), nil
}

var (
	errRESP     = errors.New("bus: malformed RESP reply")
	wordMessage = []byte("message")
)

// respReader yields pub/sub messages. Returned slices alias its buffers and
// are valid only until the next call.
type respReader struct {
	r       *bufio.Reader
	crlf    [2]byte
	scratch []byte
	channel []byte
	payload []byte
}

func newRESPReader(r io.Reader) *respReader {
	return &respReader{r: bufio.NewReaderSize(r, 16<<10)}
}

func (r *respReader) nextMessage() (channel, payload []byte, err error) {
	for {
		op, err := r.r.ReadByte()
		if err != nil {
			return nil, nil, err
		}
		switch op {
		case '+', '-', ':':
			if err = r.skipLine(); err != nil {
				return nil, nil, err
			}
		case '$':
			if err = r.skipBulk(); err != nil {
				return nil, nil, err
			}
		case '*':
			n, err := r.readInt()
			if err != nil {
				return nil, nil, err
			}
			if n < 0 {
				continue
			}
			if n > 64 {
				return nil, nil, errRESP
			}
			if n != 3 {
				if err = r.skipN(n); err != nil {
					return nil, nil, err
				}
				continue
			}
			if r.scratch, err = r.readBulk(r.scratch); err != nil {
				return nil, nil, err
			}
			if !bytes.Equal(r.scratch, wordMessage) {
				if err = r.skipN(2); err != nil {
					return nil, nil, err
				}
				continue
			}
			if r.channel, err = r.readBulk(r.channel); err != nil {
				return nil, nil, err
			}
			if r.payload, err = r.readBulk(r.payload); err != nil {
				return nil, nil, err
			}
			return r.channel, r.payload, nil
		default:
			return nil, nil, errRESP
		}
	}
}

func (r *respReader) readBulk(dst []byte) ([]byte, error) {
	if err := r.expect('$'); err != nil {
		return nil, err
	}
	return r.take(dst, true)
}

func (r *respReader) skipBulk() error {
	_, err := r.take(nil, false)
	return err
}

func (r *respReader) skipN(n int) error {
	for i := 0; i < n; i++ {
		if err := r.skipValue(); err != nil {
			return err
		}
	}
	return nil
}

func (r *respReader) skipValue() error {
	op, err := r.r.ReadByte()
	if err != nil {
		return err
	}
	switch op {
	case '+', '-', ':':
		return r.skipLine()
	case '$':
		return r.skipBulk()
	case '*':
		n, err := r.readInt()
		if err != nil || n > 64 {
			if err == nil {
				err = errRESP
			}
			return err
		}
		if n < 0 {
			return nil
		}
		return r.skipN(n)
	default:
		return errRESP
	}
}

func (r *respReader) take(dst []byte, keep bool) ([]byte, error) {
	n, err := r.readInt()
	if err != nil || n > maxFrameBytes {
		if err == nil {
			err = ErrFrameTooLarge
		}
		return nil, err
	}
	if n < 0 {
		return nil, nil
	}
	if !keep {
		if _, err = io.CopyN(io.Discard, r.r, int64(n)); err != nil {
			return nil, err
		}
		return nil, r.readCRLF()
	}
	if cap(dst) < n {
		dst = make([]byte, n)
	}
	dst = dst[:n]
	if _, err = io.ReadFull(r.r, dst); err != nil {
		return nil, err
	}
	if err = r.readCRLF(); err != nil {
		return nil, err
	}
	return dst, nil
}

func (r *respReader) expect(prefix byte) error {
	got, err := r.r.ReadByte()
	if err != nil {
		return err
	}
	if got != prefix {
		return errRESP
	}
	return nil
}

func (r *respReader) skipLine() error {
	line, err := r.r.ReadSlice('\n')
	if err != nil {
		return err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return errRESP
	}
	return nil
}

func (r *respReader) readInt() (int, error) {
	line, err := r.r.ReadSlice('\n')
	if err != nil {
		return 0, err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return 0, errRESP
	}
	return atoi(line[:len(line)-2])
}

func (r *respReader) readCRLF() error {
	if _, err := io.ReadFull(r.r, r.crlf[:]); err != nil {
		return err
	}
	if r.crlf[0] != '\r' || r.crlf[1] != '\n' {
		return errRESP
	}
	return nil
}

func atoi(b []byte) (int, error) {
	if len(b) == 0 {
		return 0, errRESP
	}
	sign := 1
	i := 0
	if b[0] == '-' {
		sign = -1
		i++
		if i == len(b) {
			return 0, errRESP
		}
	}
	n := 0
	for ; i < len(b); i++ {
		d := int(b[i] - '0')
		if d > 9 {
			return 0, errRESP
		}
		if n > (1<<30)/10 {
			return 0, ErrFrameTooLarge
		}
		n = n*10 + d
	}
	return sign * n, nil
}
