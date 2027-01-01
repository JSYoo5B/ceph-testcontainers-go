package clusterutil

import (
	"time"

	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
)

// WaitReady replaces the readiness wait of a container with strategies that
// together have timeout. testcontainers.WithWaitStrategy would end them after
// 60 seconds, whatever timeout the strategies themselves ask for.
func WaitReady(timeout time.Duration, strategies ...wait.Strategy) testcontainers.CustomizeRequestOption {
	return testcontainers.WithWaitStrategyAndDeadline(timeout, boundStrategies(timeout, strategies)...)
}

// AlsoWaitReady adds strategies to the readiness wait of a container. The
// earlier wait and strategies together have timeout.
func AlsoWaitReady(timeout time.Duration, strategies ...wait.Strategy) testcontainers.CustomizeRequestOption {
	return testcontainers.WithAdditionalWaitStrategyAndDeadline(timeout, boundStrategies(timeout, strategies)...)
}

// boundStrategies gives timeout to each strategy without one of its own,
// which would otherwise end after its default of 60 seconds.
func boundStrategies(timeout time.Duration, strategies []wait.Strategy) []wait.Strategy {
	for _, strategy := range strategies {
		if s, ok := strategy.(wait.StrategyTimeout); !ok || s.Timeout() != nil {
			continue
		}
		switch s := strategy.(type) {
		case *wait.ExecStrategy:
			s.WithStartupTimeout(timeout)
		case *wait.HTTPStrategy:
			s.WithStartupTimeout(timeout)
		case *wait.LogStrategy:
			s.WithStartupTimeout(timeout)
		case *wait.HostPortStrategy:
			s.WithStartupTimeout(timeout)
		case *wait.FileStrategy:
			s.WithStartupTimeout(timeout)
		}
	}
	return strategies
}
