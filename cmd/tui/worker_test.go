package main

import (
	"anyagent/pkg/bus"
	"anyagent/pkg/worker"
)

func init() {
	bus.SetDefaultTenantHook(func(tenantID string, b *bus.Bus) {
		worker.AttachTenant(tenantID, b)
	})
}
