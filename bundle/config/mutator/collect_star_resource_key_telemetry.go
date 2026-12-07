package mutator

import (
	"context"
	"strings"

	"github.com/databricks/cli/bundle"
	"github.com/databricks/cli/libs/diag"
)

// CollectStarResourceKeyTelemetry records in telemetry whether a resource key contains
// "*". A --select pattern matches such a key like any other, so it may select more than
// that one resource; the bit shows how many bundles have one.
func CollectStarResourceKeyTelemetry() bundle.Mutator {
	return &collectStarResourceKeyTelemetry{}
}

type collectStarResourceKeyTelemetry struct{}

func (*collectStarResourceKeyTelemetry) Name() string {
	return "CollectStarResourceKeyTelemetry"
}

func (*collectStarResourceKeyTelemetry) Apply(_ context.Context, b *bundle.Bundle) diag.Diagnostics {
	for _, group := range b.Config.Resources.AllResources() {
		for name := range group.Resources {
			if strings.Contains(name, "*") {
				b.Telemetry.ResourceKeyHasStar = true
			}
		}
	}
	return nil
}
