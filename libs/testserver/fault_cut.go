package testserver

import (
	"errors"
	"fmt"
	"net"
	"net/http"
	"strconv"
	"strings"
)

// cutConnection cuts the client connection of w as cut says, after resp when cut sends part of it.
func cutConnection(w http.ResponseWriter, cut FaultCut, resp EncodedResponse) error {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		return errors.New("the response writer does not support hijacking")
	}
	conn, _, err := hijacker.Hijack()
	if err != nil {
		return err
	}
	if cut == FaultReset {
		// Without linger the close sends RST instead of FIN, so the client reads "connection
		// reset by peer" ("forcibly closed by the remote host" on Windows).
		if tcp, ok := conn.(*net.TCPConn); ok {
			_ = tcp.SetLinger(0)
		}
		return conn.Close()
	}
	defer conn.Close()
	return writeTruncated(conn, resp)
}

// writeTruncated sends resp with the first half of its body, promising one byte more than the
// whole body, so the client reads "unexpected EOF" in the body when the connection closes.
func writeTruncated(conn net.Conn, resp EncodedResponse) error {
	var head strings.Builder
	fmt.Fprintf(&head, "HTTP/1.1 %d %s\r\n", resp.StatusCode, http.StatusText(resp.StatusCode))
	for key, values := range resp.Headers {
		if http.CanonicalHeaderKey(key) == "Content-Length" {
			continue
		}
		for _, value := range values {
			fmt.Fprintf(&head, "%s: %s\r\n", key, value)
		}
	}
	head.WriteString("Content-Length: " + strconv.Itoa(len(resp.Body)+1) + "\r\n\r\n")
	_, err := conn.Write(append([]byte(head.String()), resp.Body[:len(resp.Body)/2]...))
	return err
}
