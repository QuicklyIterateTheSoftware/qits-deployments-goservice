package contracts_test

import (
	"testing"

	certificatesgoldenmasters "qits.wohlben.eu/qits-certificates-golden-masters"
	eventsgoldenmasters "qits.wohlben.eu/qits-events-golden-masters"
	"qits.wohlben.eu/qits-eventstream-golib"
	idpgoldenmasters "qits.wohlben.eu/qits-idp-golden-masters"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	"qits.wohlben.eu/qits-integrations-golib/toggles"
	togglesgoldenmasters "qits.wohlben.eu/qits-toggles-golden-masters"

	"qits.wohlben.eu/qits-deployments-goservice/internal/certificate"
	"qits.wohlben.eu/qits-deployments-goservice/internal/toggle"
)

func ownPacts(t *testing.T) []contracts.ConsumerPact {
	return []contracts.ConsumerPact{
		contracts.IdpPact(t, idpgoldenmasters.FS, contracts.IdpCalls{
			Discover:        auth.PactDiscover,
			JWKS:            auth.PactJWKS,
			Mint:            auth.PactMint,
			Grant:           auth.PactGrant,
			IntrospectToken: auth.PactIntrospectToken,
		}),
		contracts.EventsPact(t, eventsgoldenmasters.FS, contracts.EventsCalls{
			Publish:  eventstream.PactPublish,
			Body:     eventstream.PactEventBody,
			Newest:   eventstream.PactNewest,
			After:    eventstream.PactAfter,
			PageSize: eventstream.PactPageSize,
			Listeners: []contracts.CatchUpListener{
				{ConsumerID: certificate.ListenerID, Names: certificate.Events},
			},
		}),
		contracts.CertificatesPact(t, certificatesgoldenmasters.FS, contracts.CertificatesCalls{
			Fetch: tlscert.PactFetch,
		}),
		contracts.TogglesPact(t, togglesgoldenmasters.FS, contracts.TogglesCalls{
			Bool: toggles.PactBool,
		}, toggle.Slug),
	}
}

func TestOwnPacts(t *testing.T) {
	for _, p := range ownPacts(t) {
		p.Run(t)
	}
}

func TestEveryCallHasAPact(t *testing.T) {
	contracts.Guard(t, contracts.GuardOptions{
		Pacts: ownPacts(t),
		Excluded: map[string]string{
			"internal/proxy.NewLegacyProxy": "strangler reverse proxy forwarding verbatim to Java qits-deployments-service during migration (removed in qits-4281)",
		},
	})
}
