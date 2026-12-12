package bus

import (
	"bufio"
	"errors"
	"io"
	"strconv"
)

// appendCommand appends one RESP array of bulk strings to dst.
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
	dst = append(dst, '\r', '\n')
	return dst
}

// appendPublish appends PUBLISH channel frame where frame is already encoded.
func appendPublish(dst []byte, channel string, frame []byte) []byte {
	dst = append(dst, '*', '3', '\r', '\n')
	dst = appendBulk(dst, "PUBLISH")
	dst = appendBulk(dst, channel)
	dst = append(dst, '$')
	dst = strconv.AppendInt(dst, int64(len(frame)), 10)
	dst = append(dst, '\r', '\n')
	dst = append(dst, frame...)
	dst = append(dst, '\r', '\n')
	return dst
}

var errRESP = errors.New("bus: malformed RESP reply")

// respReader reads the small subset of RESP a subscriber needs.
type respReader struct {
	r *bufio.Reader
}

func newRESPReader(r io.Reader) *respReader { return &respReader{r: bufio.NewReaderSize(r, 16<<10)} }

func (r *respReader) readLine() ([]byte, error) {
	line, err := r.r.ReadSlice('\n')
	if err != nil {
		return nil, err
	}
	if len(line) < 2 || line[len(line)-2] != '\r' {
		return nil, errRESP
	}
	return line[:len(line)-2], nil
}

// readValue returns a string, int64, []byte, nil, or []any depending on the
// prefix. Errors are returned as error values.
func (r *respReader) readValue() (any, error) {
	prefix, err := r.r.ReadByte()
	if err != nil {
		return nil, err
	}
	switch prefix {
	case '+':
		line, err := r.readLine()
		return string(line), err
	case '-':
		line, _ := r.readLine()
		return nil, errors.New("bus: redis error: " + string(line))
	case ':':
		line, err := r.readLine()
		if err != nil {
			return nil, err
		}
		return strconv.ParseInt(string(line), 10, 64)
	case '$':
		line, err := r.readLine()
		if err != nil {
			return nil, err
		}
		n, err := strconv.Atoi(string(line))
		if err != nil {
			return nil, errRESP
		}
		if n < 0 {
			return nil, nil
		}
		buf := make([]byte, n+2)
		if _, err := io.ReadFull(r.r, buf); err != nil {
			return nil, err
		}
		if buf[n] != '\r' || buf[n+1] != '\n' {
			return nil, errRESP
		}
		return buf[:n], nil
	case '*':
		line, err := r.readLine()
		if err != nil {
			return nil, err
		}
		n, err := strconv.Atoi(string(line))
		if err != nil {
			return nil, errRESP
		}
		if n < 0 {
			return nil, nil
		}
		out := make([]any, 0, n)
		for i := 0; i < n; i++ {
			value, err := r.readValue()
			if err != nil {
				return nil, err
			}
			out = append(out, value)
		}
		return out, nil
	default:
		return nil, errRESP
	}
}
