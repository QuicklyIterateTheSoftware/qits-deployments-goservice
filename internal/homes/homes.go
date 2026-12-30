// Package homes keeps under which id nodes-control has each service (qits-5343), and what of a takeover is still to
// be done. nodes-control writes them all (qits-5768).
package homes

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"

	"qits.wohlben.eu/qits-deployments-goservice/internal/domain"
	"qits.wohlben.eu/qits-deployments-goservice/internal/store"
	"qits.wohlben.eu/qits-integrations-golib/db"
)

// State is where a service is at home, or between which two it moves.
type State string

const (
	// Docker: nodes-control does not have the service, so nobody writes it. So is every service that has no row.
	Docker State = "docker"
	// TakingOver: nodes-control was asked to take the service over, and has not said that it has.
	TakingOver State = "taking-over"
	// Nodes: nodes-control writes the service.
	Nodes State = "nodes"
	// HandingBack: nodes-control was asked to leave the service alone, and has not said that it does.
	HandingBack State = "handing-back"
	// Removing: nodes-control was asked to remove the service.
	Removing State = "removing"
)

// Moving tells whether that is between two homes, where nobody writes the service.
func (s State) Moving() bool { return s == TakingOver || s == HandingBack || s == Removing }

// Home is one service's.
type Home struct {
	Service     string // its name in the swarm
	Application string // <environment id>:<application>
	State       State
	ID          string // at nodes-control; "" when it was never there
	Problem     string // what became of the last move, when that is not plain
	ChangedAt   time.Time
	ChangedBy   string
	MovingSince time.Time // zero while it does not move; Set keeps it through a move
	// TakeoverKey is the value of the application label by which nodes-control finds the service while it takes it over.
	TakeoverKey string
	// Swarm is how nodes-control knows the swarm that the service runs in, "" for the platform's own. It stays with the
	// row in every State.
	Swarm string
}

// Homes is the table, kept in memory as well: this process is the only one that writes it, and the answer
// must not depend on whether the database can be reached right now.
type Homes struct {
	pool *db.Pool

	mu sync.RWMutex
	of map[string]Home
}

// ErrNotStored marks an error of the tables: it is not known whether a home was stored.
var ErrNotStored = errors.New("the home of a service may not be stored")

type notStored struct{ cause error }

func (n notStored) Error() string        { return n.cause.Error() }
func (n notStored) Unwrap() error        { return n.cause }
func (n notStored) Is(target error) bool { return target == ErrNotStored }

// Load reads the table. The service does not start without it.
func Load(ctx context.Context, pool *db.Pool) (*Homes, error) {
	rows, err := store.New(pool).ListServiceHomes(ctx)
	if err != nil {
		return nil, err
	}
	h := &Homes{pool: pool, of: make(map[string]Home, len(rows))}
	for _, r := range rows {
		home := Home{Service: r.Service, Application: r.Application, State: State(r.Home), ChangedAt: r.ChangedAt, ChangedBy: r.ChangedBy, Swarm: r.Swarm}
		if r.NodesID != nil {
			home.ID = *r.NodesID
		}
		if r.Problem != nil {
			home.Problem = *r.Problem
		}
		if r.MovingSince != nil {
			home.MovingSince = *r.MovingSince
		}
		if r.TakeoverKey != nil {
			home.TakeoverKey = *r.TakeoverKey
		}
		h.of[r.Service] = home
	}
	return h, nil
}

// Of is the home of a service by its name in the swarm. The seed stack's name of a service, qits_<name>, is
// another service.
func (h *Homes) Of(service string) Home {
	h.mu.RLock()
	defer h.mu.RUnlock()
	if home, ok := h.of[service]; ok {
		return home
	}
	return Home{Service: service, State: Docker}
}

// Away are the services that nodes-control has, or is taking over or handing back, by name.
func (h *Homes) Away() []Home {
	return slices.DeleteFunc(h.All(), func(home Home) bool { return home.State == Docker })
}

// All are the services that nodes-control has or had, by name.
func (h *Homes) All() []Home {
	h.mu.RLock()
	defer h.mu.RUnlock()
	out := make([]Home, 0, len(h.of))
	for _, home := range h.of {
		out = append(out, home)
	}
	slices.SortFunc(out, func(a, b Home) int { return strings.Compare(a.Service, b.Service) })
	return out
}

// Set stores a home, and answers once it is stored. In doubt the new one counts in memory for
// a service on the way to nodes-control, also when the database did not say that it has the row.
func (h *Homes) Set(ctx context.Context, home Home) error {
	home.ChangedAt = time.Now().UTC().Truncate(time.Microsecond)
	if home.State != TakingOver {
		home.TakeoverKey = ""
	}
	h.mu.Lock()
	before, had := h.of[home.Service]
	switch {
	case !home.State.Moving():
		home.MovingSince = time.Time{}
	case before.State.Moving() && before.ID == home.ID:
		home.MovingSince = before.MovingSince
	default:
		home.MovingSince = home.ChangedAt
	}
	if home.State != Docker {
		h.of[home.Service] = home
	}
	h.mu.Unlock()
	var movingSince *time.Time
	if !home.MovingSince.IsZero() {
		movingSince = &home.MovingSince
	}
	err := domain.InTx(ctx, h.pool, func(tx pgx.Tx) error {
		return store.New(tx).SetServiceHome(ctx, store.SetServiceHomeParams{
			Service: home.Service, Application: home.Application, Home: string(home.State), NodesID: orNil(home.ID),
			Problem: orNil(home.Problem), ChangedAt: home.ChangedAt, ChangedBy: home.ChangedBy,
			MovingSince: movingSince, TakeoverKey: orNil(home.TakeoverKey), Swarm: home.Swarm,
		})
	})
	h.mu.Lock()
	defer h.mu.Unlock()
	switch {
	case err == nil:
		h.of[home.Service] = home
	case had && before.State != Docker:
		h.of[home.Service] = before
	}
	if err != nil {
		return notStored{err}
	}
	return nil
}

// Forget drops the row of a service that is gone.
func (h *Homes) Forget(ctx context.Context, service string) error {
	err := domain.InTx(ctx, h.pool, func(tx pgx.Tx) error { return store.New(tx).DeleteServiceHome(ctx, service) })
	if err != nil {
		return notStored{err}
	}
	h.mu.Lock()
	delete(h.of, service)
	h.mu.Unlock()
	return nil
}

func orNil(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}
