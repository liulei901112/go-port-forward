package forward

import "time"

const defaultStatsSampleInterval = 10 * time.Second

// AlertOptions configures optional threshold-based webhook alerts.
type AlertOptions struct {
	Enabled                    bool
	Interval                   time.Duration
	Cooldown                   time.Duration
	ErrorRulesThreshold        int
	ActiveConnectionsThreshold int
	TrafficRateMBThreshold     int
	WebhookURL                 string
}

// ManagerOptions carries optional runtime tuning for the Manager.
type ManagerOptions struct {
	StatsSampleInterval time.Duration
	Alerts              AlertOptions
}

func (o ManagerOptions) normalized() ManagerOptions {
	if o.StatsSampleInterval <= 0 {
		o.StatsSampleInterval = defaultStatsSampleInterval
	}
	if o.Alerts.Interval <= 0 {
		o.Alerts.Interval = 30 * time.Second
	}
	if o.Alerts.Cooldown <= 0 {
		o.Alerts.Cooldown = 5 * time.Minute
	}
	return o
}
