package api

import (
	"context"
	"strings"

	"qits.wohlben.eu/qits-deployments-goservice/internal/deploy"
	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-integrations-golib/auth"
)

// credentialCLI is the credential_type of a person's own sign-in, at the CLI or in the browser. The
// idp sets it on no other token.
const credentialCLI = "cli"

// isPerson reports whether the token proves a person's own sign-in (qits-5003), by the rule of
// qits-release (internal/requests/approvers.go) and refusing two more: a token another service
// exchanged for the person, and a commissioned client's name. What an agent, a desk or a service
// holds is refused whatever roles it has. A token that does not say what it is belongs to nobody.
func isPerson(c *auth.Claims) bool {
	return c != nil &&
		c.CredentialType == credentialCLI &&
		c.ContextKind == "" &&
		len(c.Act) == 0 &&
		strings.TrimSpace(c.Subject) != "" && !strings.HasPrefix(c.Subject, auth.DynamicClientPrefix) &&
		!hasClientGroup(c) &&
		(c.HasRole("qits:admin") || c.HasRole("qits:admin-agent"))
}

func hasClientGroup(c *auth.Claims) bool {
	for _, g := range c.Groups {
		if strings.HasPrefix(g, "clients/") {
			return true
		}
	}
	return false
}

func deciderFrom(ctx context.Context) deploy.Decider {
	return deploy.Decider{Name: actorStr(ctx), Person: isPerson(auth.ClaimsFrom(ctx))}
}

// requirePerson also refuses where the token check is off: without a token nobody is a person.
func requirePerson(ctx context.Context) error {
	if !isPerson(auth.ClaimsFrom(ctx)) {
		return domain.Forbidden("only a person can decide what is public, with their own sign-in: no agent, no desk and no service")
	}
	return nil
}
