package limiter

import "strings"

// PriorityHeader is the canonical HTTP header used to convey request criticality.
const PriorityHeader = "X-Request-Priority"

// Priority classifies request criticality for priority-aware load shedding.
// Lower numeric values indicate higher priority.
type Priority int

const (
	// PriorityCritical represents high-value interactive work such as checkout or payment.
	PriorityCritical Priority = iota
	// PriorityNormal represents standard user-facing requests.
	PriorityNormal
	// PriorityBestEffort represents sheddable background or non-essential work
	// such as recommendations, analytics, or telemetry.
	PriorityBestEffort
)

// String returns the canonical lowercase name of the priority level.
func (p Priority) String() string {
	switch p {
	case PriorityCritical:
		return "critical"
	case PriorityNormal:
		return "normal"
	case PriorityBestEffort:
		return "best_effort"
	default:
		return "normal"
	}
}

// ParsePriority parses a priority string, defaulting to PriorityNormal for unknown values.
func ParsePriority(raw string) Priority {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "critical", "crit", "p0", "high":
		return PriorityCritical
	case "best_effort", "best-effort", "besteffort", "low", "p2":
		return PriorityBestEffort
	case "normal", "default", "p1", "":
		return PriorityNormal
	default:
		return PriorityNormal
	}
}
