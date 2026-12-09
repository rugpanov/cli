package zerobus

import (
	"errors"
	"net"
	"testing"

	"github.com/databricks/databricks-sdk-go"
	"github.com/databricks/databricks-sdk-go/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeriveEndpoint(t *testing.T) {
	cases := []struct {
		host, cloud, region, want string
	}{
		{"https://e2-dogfood.staging.cloud.databricks.com", "aws", "us-west-2", "https://123.zerobus.us-west-2.staging.cloud.databricks.com"},
		{"https://hilly-hazel-waltz.staging.databricks.com", "aws", "us-west-2", "https://123.zerobus.us-west-2.staging.cloud.databricks.com"},
		{"https://dbc-1234.cloud.databricks.com", "aws", "us-east-1", "https://123.zerobus.us-east-1.cloud.databricks.com"},
		{"https://adb-123.4.azuredatabricks.net", "azure", "eastus2", "https://123.zerobus.eastus2.azuredatabricks.net"},
		{"https://123.0.gcp.databricks.com", "gcp", "us-east1", "https://123.zerobus.us-east1.gcp.databricks.com"},
	}
	for _, c := range cases {
		got, err := DeriveEndpoint(c.host, "123", c.cloud, c.region)
		require.NoError(t, err, c.host)
		assert.Equal(t, c.want, got, c.host)
	}
}

func TestDeriveEndpointRefusesNonPublic(t *testing.T) {
	cases := []struct{ host, cloud, region, id string }{
		{"https://dbc-1.cloud.databricks.us", "aws", "us-gov-west-1", "123"},
		{"https://adb-1.2.databricks.azure.cn", "azure", "chinaeast2", "123"},
		{"https://ws.dev.databricks.com", "aws", "us-west-2", "123"},
		{"https://dbc-1.cloud.databricks.com", "oracle", "us-west-2", "123"},
		{"https://dbc-1.cloud.databricks.com", "aws", "", "123"},
		{"https://dbc-1.cloud.databricks.com", "aws", "us-west-2", "abc"},
	}
	for _, c := range cases {
		_, err := DeriveEndpoint(c.host, c.id, c.cloud, c.region)
		assert.Error(t, err, c.host)
	}
}

func TestWithHintKeepsExitCode(t *testing.T) {
	err := WithHint(WithExit(ExitUnavailable, errors.New("unreachable")), "pass --endpoint")
	assert.EqualError(t, err, "unreachable. pass --endpoint")
	var exit *ExitError
	require.ErrorAs(t, err, &exit)
	assert.Equal(t, ExitUnavailable, exit.Code)
}

func TestIsUnavailable(t *testing.T) {
	assert.True(t, IsUnavailable(WithExit(ExitUnavailable, errors.New("x"))))
	assert.True(t, IsUnavailable(WithExit(1, &net.DNSError{Err: "no such host", Name: "x"})))
	assert.False(t, IsUnavailable(WithExit(ExitInvalidInput, errors.New("x"))))
}

func TestValidRegion(t *testing.T) {
	for _, r := range []string{"us-west-2", "eu-central-1", "us-gov-west-1", "eastus2", "westeurope", "eastus", "us-east1", "europe-west3"} {
		assert.True(t, ValidRegion(r), r)
	}
	for _, r := range []string{"", "US-WEST-2", "us west 2", "us_west_2", "https://x", "-us", "us-"} {
		assert.False(t, ValidRegion(r), r)
	}
}

func TestBuiltEndpointHintNamesTheRegionSource(t *testing.T) {
	b := BuiltEndpoint{Endpoint: "https://1.zerobus.us-west-9.cloud.databricks.com", WorkspaceID: "1", Cloud: "aws", Region: "us-west-9", RegionSource: FlagRegion}
	h := BuiltEndpointHint(b)
	assert.Contains(t, h, "Check that us-west-9 is the workspace's region")
	assert.Contains(t, h, "--endpoint")

	b.RegionSource = RegionFromMetastore
	assert.NotContains(t, BuiltEndpointHint(b), "Check that")
}

func TestResolveEndpointRefusesNonPublicHostBeforeAnyCall(t *testing.T) {
	for _, host := range []string{"https://dbc-1.cloud.databricks.us", "https://adb-1.2.databricks.azure.cn", "https://ws.dev.databricks.com"} {
		w := &databricks.WorkspaceClient{Config: &config.Config{Host: host, WorkspaceID: "1"}}
		_, err := ResolveEndpoint(t.Context(), w, "us-gov-west-1", FlagRegion)
		require.Error(t, err, host)
		assert.Contains(t, err.Error(), "--region and zerobus_region don't help: pass the full endpoint with --endpoint", host)
		var exit *ExitError
		require.ErrorAs(t, err, &exit)
		assert.Equal(t, ExitConfig, exit.Code)
	}
}
