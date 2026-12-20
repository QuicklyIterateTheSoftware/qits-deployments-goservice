// Package certificate holds the platform's public certificate in memory (qits-3258): the
// deployer's files at start, then each new certificate from qits-certificates, with no restart.
package certificate

import (
	"context"
	"os"
	"strings"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-eventstream-golib"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
)

// ListenerID is the durable listener's consumer id. It is storage: never change it.
const ListenerID = "qits-deployments-goservice.certificates"

// Events are the qits-certificates events that may bring a new certificate.
var Events = []string{tlscert.EventIssued, tlscert.EventExpiring}

// FromEnv returns the holder for `tls: wildcard`, or nil when neither file is named.
func FromEnv(opts tlscert.Options) (*tlscert.Holder, error) {
	if strings.TrimSpace(os.Getenv(tlscert.EnvCertFile)) == "" && strings.TrimSpace(os.Getenv(tlscert.EnvKeyFile)) == "" {
		return nil, nil
	}
	return tlscert.New(opts)
}

// Listener asks the holder to fetch when an event announces a new certificate.
func Listener(h *tlscert.Holder) eventstream.Listener {
	return eventstream.Listener{
		ConsumerID: ListenerID,
		Names:      Events,
		Handle: func(_ context.Context, _ pgx.Tx, f eventstream.Frame) error {
			return h.HandleEvent(f.Name, []byte(f.Payload))
		},
	}
}
