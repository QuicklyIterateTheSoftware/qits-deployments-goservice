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

	"qits.wohlben.eu/qits-deployments-goservice/docs"
	"qits.wohlben.eu/qits-deployments-goservice/internal/api"
	"qits.wohlben.eu/qits-deployments-goservice/internal/bus"
	"qits.wohlben.eu/qits-deployments-goservice/internal/certificate"
	"qits.wohlben.eu/qits-deployments-goservice/internal/dbmoves"
	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/egress"
	"qits.wohlben.eu/qits-deployments-goservice/internal/hostclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/publicclaims"
	"qits.wohlben.eu/qits-deployments-goservice/internal/splitcheck"
	"qits.wohlben.eu/qits-deployments-goservice/internal/swarm"
	"qits.wohlben.eu/qits-deployments-goservice/internal/toggle"
)

func TestOpenAPI(t *testing.T) {
	h := &api.Handlers{
		DisableAuth:  true,
		HostChecker:  &hostclaims.Checker{},
		SplitChecker: &splitcheck.Checker{},
		Deploy:       &deploy.Engine{},
		DBMoves:      &dbmoves.Service{},
		Egress:       &egress.Service{},
		PublicClaims: &publicclaims.Service{},
		Driver:       &swarm.Driver{},
	}
	contracts.CheckOpenAPI(t, contracts.OpenAPIOptions{
		File:     docs.OpenAPIFile,
		Register: func(m contracts.Mux) { h.Register(m) },
	})
}

func ownPacts(t *testing.T) []contracts.ConsumerPact {
	return []contracts.ConsumerPact{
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
				{ConsumerID: bus.ConsumerCertificateRollout, Names: []string{"CertificateIssued", "CertificateExpiring"}},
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
			"internal/proxy.NewLegacyProxy":                  "strangler reverse proxy forwarding verbatim to Java qits-deployments-service during migration (removed in qits-4281)",
			"internal/peers.BreakGlass.Do":                   "EdgeBreakGlass transport wrapper invoked by GitHostClient and IdpServiceClient",
			"internal/peers.GitHostClient.ReadBlob":          "calls qits-githost-goservice blob read for deployments.yml/egress.yml/public.yml",
			"internal/peers.IdpServiceClient.doWithRetry":    "calls qits-idp-service service-clients CRUD/rotate API for idp:client provisioning",
			"internal/peers.GitHostClient.ProjectWrapper":    "calls qits-githost-goservice project repositories listing for project egress grants",
			"internal/peers.GitHostClient.RepositoryName":    "calls qits-githost-goservice repository-records lookup",
			"internal/peers.ArtifactsClient.Purge":           "calls qits-artifacts-goservice purge on application decommission",
			"internal/peers.EgressClient.HeldVersion":        "calls qits-egress-service GET /egress/api/grant-table",
			"internal/peers.EgressClient.PutGrantTable":      "calls qits-egress-service PUT /egress/api/grant-table",
			"internal/peers.CertificatesClient.FetchWildcard": "calls qits-certificates-service GET /certificates/api/public-certificate for wildcard deploy delivery",
			"internal/peers.CertificatesClient.PutOwn":       "calls qits-certificates-service PUT /certificates/api/own-certificates/{app}",
			"internal/peers.CertificatesClient.DeleteOwn":    "calls qits-certificates-service DELETE /certificates/api/own-certificates/{app}",
			"internal/peers.ProjectsClient.ListProjects":     "calls qits-projects-goservice GET /projects/api/projects",
			"internal/peers.ProjectsClient.OpenHoldIssue":    "calls qits-projects-goservice POST /projects/api/work",
			"internal/peers.ProjectsClient.ResolveHoldIssue": "calls qits-projects-goservice POST /projects/api/work/{id}/status",
			"internal/peers.ReleaseClient.GetReleaseRequest": "calls qits-release-service GET /release/api/repositories/{repo}/release-requests/{id}",
		},
	})
}
