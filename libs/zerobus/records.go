package zerobus

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
)

// ReadRecords splits a JSON array of objects, or JSON objects separated by
// whitespace (JSON Lines), into one raw JSON value per record. Values are not
// re-encoded, so numbers and key order reach the server unchanged. Like the
// SDK's unary client it only checks that each record is a JSON object; the
// server checks it against the table schema.
func ReadRecords(r io.Reader) ([]json.RawMessage, error) {
	rows, err := readRawRecords(r)
	if err != nil {
		return nil, err
	}
	for i, row := range rows {
		if row[0] != '{' {
			return nil, fmt.Errorf("record %d is not a JSON object", i+1)
		}
	}
	return rows, nil
}

func readRawRecords(r io.Reader) ([]json.RawMessage, error) {
	br := bufio.NewReader(r)
	dec := json.NewDecoder(br)
	first, err := peekNonSpace(br)
	if errors.Is(err, io.EOF) {
		return nil, nil
	}
	if err != nil {
		return nil, err
	}
	if first == '[' {
		var rows []json.RawMessage
		if err := dec.Decode(&rows); err != nil {
			return nil, fmt.Errorf("the input is not a valid JSON array: %w", err)
		}
		return rows, nil
	}
	var rows []json.RawMessage
	for n := 1; ; n++ {
		var row json.RawMessage
		if err := dec.Decode(&row); err == io.EOF {
			return rows, nil
		} else if err != nil {
			return nil, fmt.Errorf("record %d is not valid JSON: %w", n, err)
		}
		rows = append(rows, row)
	}
}

func peekNonSpace(br *bufio.Reader) (byte, error) {
	for {
		b, err := br.Peek(1)
		if err != nil {
			return 0, err
		}
		switch b[0] {
		case ' ', '\t', '\r', '\n':
			_, _ = br.ReadByte()
		default:
			return b[0], nil
		}
	}
}

// JSONArray joins records into one JSON array, the InsertRecords body format.
func JSONArray(rows []json.RawMessage) []byte {
	var buf bytes.Buffer
	buf.WriteByte('[')
	for i, row := range rows {
		if i > 0 {
			buf.WriteByte(',')
		}
		buf.Write(row)
	}
	buf.WriteByte(']')
	return buf.Bytes()
}
