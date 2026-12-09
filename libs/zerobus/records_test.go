package zerobus

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestReadRecordsFormats(t *testing.T) {
	for name, in := range map[string]string{
		"array":  `[{"id": 1}, {"id": 9223372036854775807}]`,
		"lines":  "{\"id\": 1}\n\n{\"id\": 9223372036854775807}\n",
		"inline": ` {"id": 1} {"id": 9223372036854775807}`,
	} {
		t.Run(name, func(t *testing.T) {
			rows, err := ReadRecords(strings.NewReader(in))
			require.NoError(t, err)
			require.Len(t, rows, 2)
			// Records are passed through untouched, so int64 max is not rounded.
			assert.JSONEq(t, `{"id": 9223372036854775807}`, string(rows[1]))
		})
	}
}

func TestReadRecordsEmpty(t *testing.T) {
	rows, err := ReadRecords(strings.NewReader("  \n"))
	require.NoError(t, err)
	assert.Empty(t, rows)
}

func TestReadRecordsInvalid(t *testing.T) {
	_, err := ReadRecords(strings.NewReader("{\"id\": 1}\n{\"id\": "))
	assert.ErrorContains(t, err, "record 2")
}

func TestJSONArray(t *testing.T) {
	rows := []json.RawMessage{json.RawMessage(`{"id":1}`), json.RawMessage(`{"id":2}`)}
	assert.Equal(t, `[{"id":1},{"id":2}]`, string(JSONArray(rows)))
}

func TestWorkspaceIDFromEndpoint(t *testing.T) {
	id, err := WorkspaceIDFromEndpoint("https://6051921418418893.zerobus.us-west-2.staging.cloud.databricks.com")
	require.NoError(t, err)
	assert.Equal(t, "6051921418418893", id)

	_, err = WorkspaceIDFromEndpoint("https://my-ws.cloud.databricks.com")
	assert.ErrorContains(t, err, "numeric workspace ID")
}

func TestAuthorizationDetailsRejectsBadTable(t *testing.T) {
	_, err := authorizationDetails("main.events")
	assert.ErrorContains(t, err, "catalog.schema.table")
}

func TestReadRecordsRejectsNonObjects(t *testing.T) {
	_, err := ReadRecords(strings.NewReader(`[{"id": 1}, 2]`))
	assert.ErrorContains(t, err, "record 2 is not a JSON object")
}
