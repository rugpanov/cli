package testserver

import (
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

// writeTruncated sends resp with the first half of its body, promising one byte more than the
// whole body, and closes the connection, so the client reads "unexpected EOF" in the body.
func writeTruncated(w http.ResponseWriter, resp EncodedResponse) error {
	hijacker, ok := w.(http.Hijacker)
	if !ok {
		return errors.New("the response writer does not support hijacking")
	}
	conn, _, err := hijacker.Hijack()
	if err != nil {
		return err
	}
	defer conn.Close()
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
	_, err = conn.Write(append([]byte(head.String()), resp.Body[:len(resp.Body)/2]...))
	return err
}
