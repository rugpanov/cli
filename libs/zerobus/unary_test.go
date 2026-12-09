package zerobus

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestBatchesFillUpToLimit(t *testing.T) {
	rows := []json.RawMessage{json.RawMessage(`{"a":1}`), json.RawMessage(`{"a":2}`), json.RawMessage(`{"a":3}`)}
	// [{"a":1},{"a":2}] is 17 bytes, so a 17-byte limit fits two records per batch.
	batches := Batches(rows, 17)
	assert.Len(t, batches, 2)
	assert.Len(t, batches[0], 2)
	assert.Len(t, batches[1], 1)

	assert.Len(t, Batches(rows, 1000), 1)
	assert.Empty(t, Batches(nil, 1000))
}
