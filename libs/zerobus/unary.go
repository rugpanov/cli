package zerobus

import (
	"context"
	"encoding/json"
	"fmt"

	sdk "github.com/databricks/zerobus-sdk/purego/zerobus"
)

// MaxBatchBytes matches the SDK unary client's default payload limit, just
// under the 10 MiB service limit. It counts the JSON array brackets and commas.
const MaxBatchBytes = 10*1024*1024 - 64*1024

// IngestUnary writes rows with the SDK unary client, packed into batches as
// large as MaxBatchBytes allows and sent one after another. Each batch is
// all-or-nothing, and the SDK retries retryable errors. It stops at the first
// failing batch and reports which rows were written. It returns the number of
// batches sent.
func IngestUnary(ctx context.Context, endpoint, workspaceURL string, tokens *TokenSource, rows []json.RawMessage) (int, error) {
	client, err := sdk.New(endpoint, workspaceURL)
	if err != nil {
		return 0, err
	}
	defer client.Close()
	unary, err := client.NewUnaryClientWithProvider(tokens.Table, tokens, sdk.WithUnaryJSON())
	if err != nil {
		return 0, err
	}

	written := 0
	batches := Batches(rows, MaxBatchBytes)
	for i, batch := range batches {
		// The result has no fields yet; a nil error means the batch is durable.
		if _, err := unary.IngestRecords(ctx, batch); err != nil {
			if written == 0 {
				return i, WithExit(ingestExitCode(err), fmt.Errorf("no records written (batch 1 of %d failed): %w", len(batches), err))
			}
			return i, WithExit(ExitPartiallyWritten, fmt.Errorf("records 1-%d written, records %d-%d not written (batch %d of %d failed): %w",
				written, written+1, len(rows), i+1, len(batches), err))
		}
		written += len(batch)
	}
	return len(batches), nil
}

// Batches splits rows into batches whose JSON array body (records, commas and
// brackets) is at most maxBytes. A record larger than maxBytes gets a batch of
// its own, which the SDK then rejects with a clear error.
func Batches(rows []json.RawMessage, maxBytes int) [][][]byte {
	var out [][][]byte
	var cur [][]byte
	size := 1 // the closing bracket; each record adds its length plus one separator
	for _, row := range rows {
		if len(cur) > 0 && size+len(row)+1 > maxBytes {
			out = append(out, cur)
			cur, size = nil, 1
		}
		cur = append(cur, row)
		size += len(row) + 1
	}
	if len(cur) > 0 {
		out = append(out, cur)
	}
	return out
}
