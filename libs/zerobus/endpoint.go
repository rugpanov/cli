package zerobus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/databricks/cli/libs/auth"
	"github.com/databricks/databricks-sdk-go"
	"github.com/databricks/databricks-sdk-go/apierr"
)

// cloudDomains maps the metastore's cloud to the public DNS domain of its
// Zerobus endpoints.
var cloudDomains = map[string]string{
	"aws":   "cloud.databricks.com",
	"azure": "azuredatabricks.net",
	"gcp":   "gcp.databricks.com",
}

// publicHostSuffixes are the workspace host domains of the public clouds. Hosts
// outside them (for example GovCloud's cloud.databricks.us) get no derived
// endpoint, so the CLI never points them at a public host.
var publicHostSuffixes = []string{".databricks.com", ".azuredatabricks.net"}

// DeriveEndpoint builds the Zerobus endpoint the same way the Zerobus service
// does: https://<workspace-id>.zerobus.<region>.[staging.]<cloud domain>. It
// covers production and staging workspaces in the public clouds only.
func DeriveEndpoint(host, workspaceID, cloud, region string) (string, error) {
	u, err := url.Parse(host)
	if err != nil || u.Hostname() == "" {
		return "", fmt.Errorf("the workspace host %q is not a valid URL", host)
	}
	h := strings.ToLower(u.Hostname())
	if err := checkPublicHost(host); err != nil {
		return "", err
	}
	env := ""
	if strings.Contains(h, ".staging.") {
		env = "staging."
	}
	domain, ok := cloudDomains[strings.ToLower(cloud)]
	if !ok {
		return "", fmt.Errorf("the metastore reports an unknown cloud %q", cloud)
	}
	if region == "" {
		return "", errors.New("the metastore reports no region")
	}
	if _, err := strconv.ParseUint(workspaceID, 10, 64); err != nil {
		return "", fmt.Errorf("the workspace ID %q is not numeric", workspaceID)
	}
	return fmt.Sprintf("https://%s.zerobus.%s.%s%s", workspaceID, region, env, domain), nil
}

// Flag and profile key names, used in the advice printed with errors.
const (
	FlagEndpoint       = "--endpoint"
	FlagRegion         = "--region"
	ProfileKeyEndpoint = "zerobus_endpoint"
	ProfileKeyRegion   = "zerobus_region"
)

// RegionFromMetastore is the region source when the CLI looked the region up.
const RegionFromMetastore = "the workspace's metastore"

var regionPattern = sync.OnceValue(func() *regexp.Regexp {
	return regexp.MustCompile(`^[a-z][a-z0-9]*(-[a-z0-9]+)*$`)
})

// ValidRegion reports whether region looks like a cloud region name, such as
// us-west-2 (AWS), westeurope (Azure) or us-east1 (GCP). It only catches typos
// such as spaces or capitals; whether the region exists shows when connecting.
func ValidRegion(region string) bool {
	return regionPattern().MatchString(region)
}

// BuiltEndpoint is an endpoint the CLI built from parts, with where the region
// came from, so that errors can name the part to check.
type BuiltEndpoint struct {
	Endpoint     string
	WorkspaceID  string
	Cloud        string
	Region       string
	RegionSource string // the flag or profile key, or RegionFromMetastore
}

// RegionFromUser reports whether the user gave the region.
func (b BuiltEndpoint) RegionFromUser() bool {
	return b.RegionSource != RegionFromMetastore
}

// ResolveEndpoint builds the Zerobus endpoint of the workspace w is logged in
// to. The workspace ID comes from the profile (or the workspace's public
// /.well-known/databricks-config, which the SDK reads), else from the API. The
// cloud comes from that public endpoint, else from the metastore. The region
// is region if given, else the metastore's. Only the metastore and API
// lookups need the caller to have workspace access.
func ResolveEndpoint(ctx context.Context, w *databricks.WorkspaceClient, region, regionSource string) (BuiltEndpoint, error) {
	b := BuiltEndpoint{Region: region, RegionSource: regionSource}
	host := w.Config.Host
	if err := checkPublicHost(host); err != nil {
		return b, WithExit(ExitConfig, fmt.Errorf("%w. The Zerobus endpoint of such workspaces can't be built from the region, so %s and %s don't help: pass the full endpoint with %s, or set %s in the profile",
			err, FlagRegion, ProfileKeyRegion, FlagEndpoint, ProfileKeyEndpoint))
	}

	b.WorkspaceID = w.Config.WorkspaceID
	if b.WorkspaceID == "" {
		n, err := w.CurrentWorkspaceID(ctx)
		if err != nil {
			return b, WithExit(ExitConfig, fmt.Errorf("can't find the workspace ID, which the Zerobus endpoint starts with (%w). Set workspace_id = <id> in the profile (the number after ?o= in the workspace URL), or pass the full endpoint with %s, or set %s in the profile",
				err, FlagEndpoint, ProfileKeyEndpoint))
		}
		b.WorkspaceID = strconv.FormatInt(n, 10)
	}
	b.Cloud = publicCloud(ctx, host, b.WorkspaceID)

	if b.Region == "" || b.Cloud == "" {
		summary, err := w.Metastores.Summary(ctx)
		if err != nil {
			return b, WithExit(ExitConfig, regionLookupError(err, b.Region != ""))
		}
		if b.Region == "" {
			b.Region, b.RegionSource = summary.Region, RegionFromMetastore
		}
		if b.Cloud == "" {
			b.Cloud = summary.Cloud
		}
	}
	endpoint, err := DeriveEndpoint(host, b.WorkspaceID, b.Cloud, b.Region)
	if err != nil {
		return b, WithExit(ExitConfig, fmt.Errorf("can't build the Zerobus endpoint (%w). Pass the full endpoint with %s, or set %s in the profile", err, FlagEndpoint, ProfileKeyEndpoint))
	}
	b.Endpoint = endpoint
	return b, nil
}

// regionLookupError lists every way to give the part the CLI couldn't look up.
// With haveRegion, the region was given and only the cloud was missing.
func regionLookupError(err error, haveRegion bool) error {
	why := ""
	if errors.Is(err, apierr.ErrPermissionDenied) {
		why = " The service principal has no workspace access, which this lookup needs."
	}
	if haveRegion {
		return fmt.Errorf("can't find the workspace's cloud for the Zerobus endpoint (%w).%s Pass the full endpoint with %s https://<workspace-id>.zerobus.<region>.<cloud domain>, or set %s in the profile",
			err, why, FlagEndpoint, ProfileKeyEndpoint)
	}
	return fmt.Errorf("can't look up the workspace region for the Zerobus endpoint (%w).%s Do one of these:\n"+
		"  - pass the region with %s <region>, for example %s us-west-2, or set %s = <region> in the profile;\n"+
		"  - pass the full endpoint with %s https://<workspace-id>.zerobus.<region>.<cloud domain>, or set %s in the profile;\n"+
		"  - ask an admin to give the service principal the workspace access entitlement, so the CLI can look the region up",
		err, why, FlagRegion, FlagRegion, ProfileKeyRegion, FlagEndpoint, ProfileKeyEndpoint)
}

// checkPublicHost refuses hosts whose Zerobus endpoint doesn't follow the
// public pattern.
func checkPublicHost(host string) error {
	u, err := url.Parse(host)
	if err != nil || u.Hostname() == "" {
		return fmt.Errorf("the workspace host %q is not a valid URL", host)
	}
	h := strings.ToLower(u.Hostname())
	public := false
	for _, s := range publicHostSuffixes {
		public = public || strings.HasSuffix(h, s)
	}
	if !public {
		return fmt.Errorf("the workspace host %s is not in a public Databricks cloud (for example GovCloud)", h)
	}
	if strings.Contains(h, ".dev.") {
		return fmt.Errorf("the workspace host %s is a development workspace", h)
	}
	return nil
}

// publicCloud reads the cloud from the host's public
// /.well-known/databricks-config, which needs no login. It returns "" when the
// host doesn't answer.
func publicCloud(ctx context.Context, host, workspaceID string) string {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(host, "/")+"/.well-known/databricks-config", nil)
	if err != nil {
		return ""
	}
	if workspaceID != "" {
		req.Header.Set(auth.WorkspaceIDHeader, workspaceID)
	}
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
	if err != nil {
		return ""
	}
	defer resp.Body.Close()
	var meta struct {
		CloudProvider string `json:"cloud_provider"`
	}
	if resp.StatusCode != http.StatusOK || json.NewDecoder(io.LimitReader(resp.Body, 1<<20)).Decode(&meta) != nil {
		return ""
	}
	return strings.ToLower(meta.CloudProvider)
}

// BuiltEndpointHint is added to a failed write when the CLI built the endpoint.
// It names the parts the endpoint was built from and what to do if one is wrong.
func BuiltEndpointHint(b BuiltEndpoint) string {
	check := ""
	if b.RegionFromUser() {
		check = fmt.Sprintf(" Check that %s is the workspace's region.", b.Region)
	}
	return fmt.Sprintf("The CLI built the Zerobus endpoint %s from workspace ID %s, cloud %s and region %s (from %s).%s "+
		"If the workspace uses private networking or a non-public cloud such as GovCloud, the endpoint is different: "+
		"pass the full endpoint with %s, or set %s in the profile",
		b.Endpoint, b.WorkspaceID, b.Cloud, b.Region, b.RegionSource, check, FlagEndpoint, ProfileKeyEndpoint)
}

// EndpointFormatHint explains what a given endpoint must look like and what to
// do when unsure.
func EndpointFormatHint() string {
	return fmt.Sprintf("The format is https://<workspace-id>.zerobus.<region>.<cloud domain>, and workspaces with private networking "+
		"or in a non-public cloud such as GovCloud have their own endpoint. If you are not sure of the endpoint, remove it and pass only the region with %s",
		FlagRegion)
}

// WithHint appends hint to err and keeps its exit code.
func WithHint(err error, hint string) error {
	if err == nil {
		return nil
	}
	code := 1
	if exit, ok := errors.AsType[*ExitError](err); ok {
		code = exit.Code
	}
	return &ExitError{Code: code, Err: fmt.Errorf("%w. %s", err, hint)}
}

// IsUnavailable reports whether err means the endpoint couldn't be reached or
// stayed unavailable, which is how a wrong endpoint shows up.
func IsUnavailable(err error) bool {
	if exit, ok := errors.AsType[*ExitError](err); ok && exit.Code == ExitUnavailable {
		return true
	}
	_, dns := errors.AsType[*net.DNSError](err)
	_, op := errors.AsType[*net.OpError](err)
	return dns || op
}
