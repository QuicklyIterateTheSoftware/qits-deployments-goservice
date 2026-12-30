package contracts_test

import (
	"net/http"
	"testing"

	certificatesgoldenmasters "qits.wohlben.eu/qits-certificates-golden-masters"
	eventsgoldenmasters "qits.wohlben.eu/qits-events-golden-masters"
	"qits.wohlben.eu/qits-eventstream-golib"
	idpgoldenmasters "qits.wohlben.eu/qits-idp-golden-masters"
	"qits.wohlben.eu/qits-integrations-golib/auth"
	"qits.wohlben.eu/qits-integrations-golib/contracts"
	"qits.wohlben.eu/qits-integrations-golib/tlscert"
	"qits.wohlben.eu/qits-integrations-golib/toggles"
	"qits.wohlben.eu/qits-integrations-golib/trust"
	togglesgoldenmasters "qits.wohlben.eu/qits-toggles-golden-masters"

	"qits.wohlben.eu/qits-deployments-goservice/docs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/api"
	"qits.wohlben.eu/qits-deployments-goservice/internal/backups"
	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/certificate"
	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/egress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/endpoints"
	"qits.wohlben.eu/qits-deployments-goservice/internal/feed"
	"qits.wohlben.eu/qits-deployments-goservice/internal/hostclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/names"
	"qits.wohlben.eu/qits-deployments-goservice/internal/projects"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicedge"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicingress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/splitcheck"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
)

func TestOpenAPI(t *testing.T) {
	h := &api.Handlers{
		DisableAuth:  true,
		HostChecker:  &hostclaims.Checker{},
		SplitChecker: &splitcheck.Checker{},
		Deploy:       &deploy.Engine{},
		Egress:       &egress.Service{},
		Endpoints:    &endpoints.Service{},
		Driver:       &swarm.Driver{},
		Names:        &names.Deployed{},
		PublicNames:  &publicingress.Service{},
		PublicEdge:   &publicedge.Service{},
		Backups:      &backups.Service{},
		Live:         &feed.Feed{},
	}
	contracts.CheckOpenAPI(t, contracts.OpenAPIOptions{
		File: docs.OpenAPIFile,
		Register: func(m contracts.Mux) {
			h.Register(m)
			// The probes, as newMux in main.go registers them.
			m.Handle("/deployments/q/health", http.NotFoundHandler())
			m.Handle("/deployments/q/health/", http.NotFoundHandler())
		},
	})
}

func ownPacts(t *testing.T) []contracts.ConsumerPact {
	return contracts.Merge(t,
		contracts.IdpPact(t, idpgoldenmasters.FS, contracts.IdpCalls{
			Discover:          auth.PactDiscover,
			JWKS:              auth.PactJWKS,
			Mint:              auth.PactMint,
			Grant:             auth.PactGrant,
			IntrospectToken:   auth.PactIntrospectToken,
			IntrospectSession: auth.PactIntrospectSession,
		}),
		contracts.EventsPact(t, eventsgoldenmasters.FS, contracts.EventsCalls{
			Publish:  eventstream.PactPublish,
			Body:     eventstream.PactEventBody,
			Newest:   eventstream.PactNewest,
			After:    eventstream.PactAfter,
			PageSize: eventstream.PactPageSize,
			Listeners: []contracts.CatchUpListener{
				{ConsumerID: bus.ConsumerSoftwareReleased, Names: []string{"SoftwareRelease"}},
				{ConsumerID: bus.ConsumerRepositoryRenamed, Names: []string{"RepositoryRenamed"}},
				{ConsumerID: projects.Consumer, Names: projects.Events, ReplayFromEpoch: true},
				{ConsumerID: bus.ConsumerCertificateRollout, Names: []string{"CertificateIssued", "CertificateExpiring"}},
				{ConsumerID: bus.ConsumerAutoResolve, Names: []string{"ReleaseRequestStateChanged", "ToggleChanged"}},
				{ConsumerID: certificate.ListenerID, Names: certificate.Events},
			},
		}),
		contracts.CertificatesPact(t, certificatesgoldenmasters.FS, contracts.CertificatesCalls{
			Fetch:         tlscert.PactFetch,
			IssueWorkload: trust.PactIssueWorkload,
		}),
		serviceClientsPact(t),
		projectsPact(t),
		nodesControlPact(t),
		githostPact(t),
		releasePact(t),
		artifactsPact(t),
		dnsPact(t),
		certificateEventsPact(t),
		softwareReleasePact(t),
		repositoryRenamedPact(t),
		projectLifecyclePact(t),
		contracts.TogglesPact(t, togglesgoldenmasters.FS, contracts.TogglesCalls{Bool: toggles.PactBool}, "toggles-smoke"),
		waitedForRequestsPact(t),
		waitedForChangesPact(t),
		togglesChangePact(t),
	)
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
			"internal/deploy.reachService":                    "asks the new copy of any application that moves for its /, by its name; every answer below 500 will do",
			"internal/swarm.Registry.has":                     "asks the registry of qits-artifacts whether it has an image; the registry API is not in its openapi.yml",
			"internal/peers.BreakGlass.Do":                    "EdgeBreakGlass transport wrapper invoked by GitHostClient and IdpServiceClient",
			"internal/peers.EgressClient.HeldVersion":         "calls qits-egress-service GET /egress/api/grant-table",
			"internal/peers.EgressClient.PutGrantTable":       "calls qits-egress-service PUT /egress/api/grant-table",
			"internal/peers.CertificatesClient.FetchWildcard": "calls qits-certificates-service GET /certificates/api/public-certificate for wildcard deploy delivery",
			"internal/peers.CertificatesClient.PutOwn":        "calls qits-certificates-service PUT /certificates/api/own-certificates/{app}",
			"internal/peers.CertificatesClient.DeleteOwn":     "calls qits-certificates-service DELETE /certificates/api/own-certificates/{app}",
			"internal/publicmgmt.Client.PutBinary":            "dials a standalone public-endpoint machine directly over mTLS ALPN public-ingress-mgmt/1 to push a signed binary; not a platform service with an openapi.yml",
			"internal/publicmgmt.Client.doJSON":               "dials a standalone public-endpoint machine directly over mTLS ALPN public-ingress-mgmt/1 for enrollment, status, certificate, and trust-anchor management; not a platform service with an openapi.yml",
		},
	})
}
