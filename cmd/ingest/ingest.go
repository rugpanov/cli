package ingest

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/databricks/cli/cmd/root"
	"github.com/databricks/cli/libs/auth/storage"
	"github.com/databricks/cli/libs/cmdctx"
	"github.com/databricks/cli/libs/cmdio"
	"github.com/databricks/cli/libs/log"
	zb "github.com/databricks/cli/libs/zerobus"
	"github.com/databricks/databricks-sdk-go"
	"github.com/databricks/databricks-sdk-go/config"
	"github.com/spf13/cobra"
)

const (
	profileKeyEndpoint = zb.ProfileKeyEndpoint
	profileKeyRegion   = zb.ProfileKeyRegion

	m2mDocsURL = "https://docs.databricks.com/aws/en/dev-tools/cli/authentication#oauth-machine-to-machine-m2m-authentication"
)

type ingestResult struct {
	Table       string `json:"table"`
	Records     int    `json:"records"`
	Bytes       int    `json:"bytes"`
	Batches     int    `json:"batches"`
	Creds       string `json:"credentials"`
	TokenCached bool   `json:"token_cached"`
	Endpoint    string `json:"endpoint"`
	EndpointBy  string `json:"endpoint_source"`
	IngestMs    int64  `json:"ingest_ms"`
}

const ingestTemplate = `Ingested {{.Records}} records ({{.Bytes}} bytes) into {{.Table}} in {{.Batches}} unary batch(es) in {{.IngestMs}} ms (credentials: {{.Creds}}, {{if .TokenCached}}cached{{else}}new{{end}} token).
Endpoint: {{.Endpoint}} ({{.EndpointBy}}).
`

// GroupID is the root help group the ingest command is listed in.
const GroupID = "ingestion"

// Spec declares the ingest command.
var Spec = root.CommandSpec{
	Use:     "ingest TABLE",
	Short:   "Load JSON records or a file into a Unity Catalog table, with no SQL warehouse",
	GroupID: GroupID,
	Build:   buildCommand,
}

func buildCommand(ctx context.Context, cmd *cobra.Command) {
	var file, jsonInput, endpoint, region string
	cmd.Long = `Load JSON records into a Unity Catalog table with Zerobus, with no SQL
warehouse, cluster or Volume.

Records are read from --json, --file, or stdin, as a JSON array or as JSON
Lines (one object per line). Each record must be a JSON object; records are
sent unchanged and the server validates them against the table schema.

Records are sent with the Zerobus SDK unary client, packed into batches of up
to about 10 MB, one after another. Each batch lands completely or not at all, so
input up to 10 MB is all-or-nothing. If a batch fails, the command stops and
reports which records were written.

This command supports only OAuth machine-to-machine (M2M) profiles for now:
a profile in ~/.databrickscfg with the client ID and secret of a service
principal. User logins (databricks auth login) are not supported yet. The
service principal needs USE CATALOG, USE SCHEMA, SELECT and MODIFY on the table.

  [SERVICE_PRINCIPAL]
  host          = https://<workspace-url>
  client_id     = <client-id>
  client_secret = <client-secret>

  databricks ingest main.default.events --file events.jsonl --profile SERVICE_PRINCIPAL

The table-scoped token is cached with the CLI's login tokens and reused by
later commands for the same table until it is about to expire.

The Zerobus endpoint is https://<workspace-id>.zerobus.<region>.<cloud domain>.
It is taken from --endpoint or the profile key zerobus_endpoint. Without
them the CLI builds it: the workspace ID from the
profile, the cloud from the workspace's public configuration, and the region
from --region, the profile key zerobus_region, or the workspace's metastore.
The metastore lookup needs the service principal to have workspace access;
without it, give the region. Building works for public-cloud workspaces only:
with private networking or in a non-public cloud such as GovCloud, pass
--endpoint.

Exit codes:

  0   all records written
  1   unexpected error
  10  configuration error: endpoint or region invalid, or the endpoint can't be built
  11  the profile is not an OAuth M2M (service principal) profile
  12  the service principal's client ID or secret was rejected
  13  the service principal may not write to the table, or the table doesn't exist
  14  the table doesn't exist (reported by Zerobus after the token was issued)
  15  invalid input, or the server rejected a record; nothing from the failed batch was written
  16  partially written: earlier batches were written, the failed batch and the rest were not
  17  the service stayed unavailable, throttled or unreachable after retries

Examples:

  databricks ingest main.default.events --json '{"id": 1, "name": "alice"}' -p SERVICE_PRINCIPAL
  databricks ingest main.default.events --file events.jsonl -p SERVICE_PRINCIPAL
  cat events.jsonl | databricks ingest main.default.events -p SERVICE_PRINCIPAL`
	cmd.Args = cobra.ExactArgs(1)
	cmd.PreRunE = root.MustWorkspaceClient
	cmd.Flags().StringVar(&file, "file", "", "Read records from this file (- for stdin)")
	cmd.Flags().StringVar(&jsonInput, "json", "", "Records as an inline JSON object, array, or JSON Lines")
	cmd.Flags().StringVar(&endpoint, "endpoint", "", "Zerobus endpoint, e.g. https://<workspace-id>.zerobus.<region>.cloud.databricks.com (profile key "+profileKeyEndpoint+"); worked out from the workspace if not set")
	cmd.Flags().StringVar(&region, "region", "", "Cloud region of the workspace, e.g. us-west-2, used to build the Zerobus endpoint (profile key "+profileKeyRegion+")")
	cmd.MarkFlagsMutuallyExclusive("file", "json")

	cmd.RunE = func(cmd *cobra.Command, args []string) error {
		return withExitStatus(run(cmd, args, file, jsonInput, endpoint, region))
	}
}

// withExitStatus gives err the exit code that the zerobus package chose, so the
// process exits with it.
func withExitStatus(err error) error {
	if exit, ok := errors.AsType[*zb.ExitError](err); ok {
		return &root.ExitStatusError{Status: exit.Code, Err: err}
	}
	return err
}

func run(cmd *cobra.Command, args []string, file, jsonInput, endpoint, region string) error {
	ctx := cmd.Context()
	w := cmdctx.WorkspaceClient(ctx)
	table := args[0]

	creds, credsSource, err := profileCredentials(w)
	if err != nil {
		return err
	}

	if endpoint != "" && region != "" {
		return zb.WithExit(zb.ExitConfig, errors.New("pass either --endpoint (the full Zerobus endpoint) or --region (the CLI builds the endpoint from it), not both"))
	}
	var built zb.BuiltEndpoint
	endpoint, endpointBy, region, regionBy := endpointSettings(cmd, endpoint, region)
	if endpoint == "" {
		if region != "" && !zb.ValidRegion(region) {
			return zb.WithExit(zb.ExitConfig, fmt.Errorf("the region %q (from %s) is not a cloud region name such as us-west-2 (AWS), westeurope (Azure) or us-east1 (GCP). Fix the region, or pass the full endpoint with --endpoint", region, regionBy))
		}
		built, err = zb.ResolveEndpoint(ctx, w, region, regionBy)
		if err != nil {
			return err
		}
		endpoint, endpointBy = built.Endpoint, "built, region from "+built.RegionSource
	}
	workspaceID, err := zb.WorkspaceIDFromEndpoint(endpoint)
	if err != nil {
		return zb.WithExit(zb.ExitConfig, fmt.Errorf("the Zerobus endpoint %s (from %s) doesn't start with a workspace ID. %s", endpoint, endpointBy, zb.EndpointFormatHint()))
	}
	if w.Config.WorkspaceID != "" && workspaceID != w.Config.WorkspaceID {
		return zb.WithExit(zb.ExitConfig, fmt.Errorf("the Zerobus endpoint %s (from %s) is for workspace %s, but the profile is for workspace %s. Use the endpoint of the profile's workspace, or the profile of the endpoint's workspace", endpoint, endpointBy, workspaceID, w.Config.WorkspaceID))
	}

	in, err := openInput(cmd, file, jsonInput)
	if err != nil {
		return zb.WithExit(zb.ExitInvalidInput, err)
	}
	defer in.Close()
	rows, err := zb.ReadRecords(in)
	if err != nil {
		return zb.WithExit(zb.ExitInvalidInput, err)
	}
	if len(rows) == 0 {
		return zb.WithExit(zb.ExitInvalidInput, errors.New("no records to ingest"))
	}

	body := zb.JSONArray(rows)
	start := time.Now()
	tokens := &zb.TokenSource{Host: w.Config.Host, WorkspaceID: workspaceID, Table: table, Creds: creds, Source: credsSource}
	if store, _, err := storage.ResolveStore(ctx, ""); err == nil {
		tokens.Store = store
	} else {
		log.Debugf(ctx, "Zerobus token cache unavailable, minting a new token: %v", err)
	}
	batches, err := zb.IngestUnary(ctx, endpoint, w.Config.Host, tokens, rows)
	if err != nil && zb.IsUnavailable(err) {
		if built.Endpoint != "" {
			return zb.WithHint(err, zb.BuiltEndpointHint(built))
		}
		return zb.WithHint(err, fmt.Sprintf("Check the Zerobus endpoint %s (from %s). %s", endpoint, endpointBy, zb.EndpointFormatHint()))
	}
	if err != nil {
		return err
	}

	return cmdio.RenderWithTemplate(ctx, ingestResult{
		Table:       table,
		Records:     len(rows),
		Bytes:       len(body),
		Batches:     batches,
		Creds:       credsSource,
		TokenCached: tokens.Cached,
		Endpoint:    endpoint,
		EndpointBy:  endpointBy,
		IngestMs:    time.Since(start).Milliseconds(),
	}, "", ingestTemplate)
}

// profileCredentials returns the service principal of the current OAuth M2M
// profile. Any other kind of profile, such as a user login from
// `databricks auth login`, is refused: Zerobus needs a token scoped to the
// table, and only the client-credentials grant can issue one today.
func profileCredentials(w *databricks.WorkspaceClient) (zb.Credentials, string, error) {
	cfg := w.Config
	if cfg.ClientID != "" && cfg.ClientSecret != "" {
		source := "profile " + cfg.Profile
		if cfg.Profile == "" {
			source = "environment"
		}
		return zb.Credentials{ClientID: cfg.ClientID, ClientSecret: cfg.ClientSecret}, source, nil
	}

	name := "the current configuration"
	if cfg.Profile != "" {
		name = "profile " + cfg.Profile
	}
	authType := cfg.AuthType
	if authType == "" {
		authType = "an unknown auth type"
	}
	example := "  [SERVICE_PRINCIPAL]\n  host          = " + cfg.Host + "\n"
	if cfg.WorkspaceID != "" {
		example += "  workspace_id  = " + cfg.WorkspaceID + "\n"
	}
	example += "  client_id     = <client-id>\n  client_secret = <client-secret>\n"
	return zb.Credentials{}, "", zb.WithExit(zb.ExitNoCredentials, fmt.Errorf(
		"databricks ingest supports only OAuth M2M (service principal) profiles for now, and %s uses %s. "+
			"User logins (databricks auth login) are not supported yet. "+
			"Add a profile with a service principal that has USE CATALOG, USE SCHEMA, SELECT and MODIFY on the table to ~/.databrickscfg, "+
			"and pass it with --profile SERVICE_PRINCIPAL:\n\n%s\nSee %s",
		name, authType, example, m2mDocsURL))
}

// endpointSettings returns the endpoint and region settings with where each
// came from. Flags win over the profile, so --region overrides a
// zerobus_endpoint in the profile.
func endpointSettings(cmd *cobra.Command, endpoint, region string) (string, string, string, string) {
	switch {
	case endpoint != "":
		return endpoint, zb.FlagEndpoint, "", ""
	case region != "":
		return "", "", region, zb.FlagRegion
	}
	if v := profileValue(cmd, profileKeyEndpoint); v != "" {
		return v, "profile key " + profileKeyEndpoint, "", ""
	}
	if v := profileValue(cmd, profileKeyRegion); v != "" {
		return "", "", v, "profile key " + profileKeyRegion
	}
	return "", "", "", ""
}

// profileValue returns the key of the current profile. The SDK config only
// knows its own keys, so the file is read again for the Zerobus ones.
func profileValue(cmd *cobra.Command, key string) string {
	cfg := cmdctx.WorkspaceClient(cmd.Context()).Config
	if cfg.Profile == "" {
		return ""
	}
	file, err := config.LoadFile(cfg.ConfigFile)
	if err != nil {
		return ""
	}
	return file.Section(cfg.Profile).Key(key).String()
}

func openInput(cmd *cobra.Command, file, jsonInput string) (io.ReadCloser, error) {
	switch {
	case jsonInput != "":
		return io.NopCloser(strings.NewReader(jsonInput)), nil
	case file == "" || file == "-":
		return io.NopCloser(cmd.InOrStdin()), nil
	default:
		return os.Open(file)
	}
}
