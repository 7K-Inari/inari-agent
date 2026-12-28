package telemetry

import (
	"fmt"
	"os"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
)

// Resource identifies one service deployment instance on custom metrics.
type Resource struct {
	ServiceName           string
	ServiceVersion        string
	ServiceInstanceID     string
	DeploymentEnvironment string
}

var deploymentEnvironments = map[string]bool{
	"ci": true, "e2e": true, "development": true, "staging": true, "production": true,
}

// ResourceFromEnv resolves service resource identity without tenant identity.
func ResourceFromEnv(serviceName, version string) (Resource, error) {
	instanceID := os.Getenv("INARI_AGENT_INSTANCE_ID")
	if instanceID == "" {
		hostname, err := os.Hostname()
		if err != nil {
			return Resource{}, fmt.Errorf("resolve service instance ID: %w", err)
		}
		instanceID = hostname
	}
	environment := os.Getenv("INARI_DEPLOYMENT_ENVIRONMENT")
	if environment == "" {
		environment = "development"
	}
	if !deploymentEnvironments[environment] {
		return Resource{}, fmt.Errorf("invalid INARI_DEPLOYMENT_ENVIRONMENT %q", environment)
	}
	if version == "" {
		version = "dev"
	}
	return Resource{
		ServiceName: serviceName, ServiceVersion: version,
		ServiceInstanceID: instanceID, DeploymentEnvironment: environment,
	}, nil
}

// Wrap applies exactly the four canonical resource labels to custom collectors.
func (r Resource) Wrap(reg prometheus.Registerer) prometheus.Registerer {
	if reg == nil {
		return nil
	}
	return prometheus.WrapRegistererWith(prometheus.Labels{
		"service_name":                r.ServiceName,
		"service_version":             r.ServiceVersion,
		"service_instance_id":         r.ServiceInstanceID,
		"deployment_environment_name": r.DeploymentEnvironment,
	}, reg)
}

// NewRegistry returns a standard-runtime registry and its custom resource wrapper.
func NewRegistry(resource Resource) (*prometheus.Registry, prometheus.Registerer) {
	registry := prometheus.NewRegistry()
	registry.MustRegister(
		collectors.NewGoCollector(),
		collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}),
	)
	return registry, resource.Wrap(registry)
}
