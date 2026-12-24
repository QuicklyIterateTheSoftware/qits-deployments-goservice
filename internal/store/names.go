package store

import (
	"context"
	"maps"
	"regexp"
	"slices"
)

// EnvironmentNames is the name of each environment by its id.
func (q *Queries) EnvironmentNames(ctx context.Context) (map[string]string, error) {
	rows, err := q.ListEnvironments(ctx)
	if err != nil {
		return nil, err
	}
	names := make(map[string]string, len(rows))
	for _, r := range rows {
		names[r.ID] = r.Name
	}
	return names, nil
}

// NameOf is the name of the environment id, or nil when names has none.
func NameOf(names map[string]string, id *string) *string {
	if id == nil {
		return nil
	}
	if name, ok := names[*id]; ok {
		return &name
	}
	return nil
}

var uuidForm = regexp.MustCompile(`^[0-9a-fA-F]{8}(?:-[0-9a-fA-F]{4}){3}-[0-9a-fA-F]{12}$`)

// IsUUID says whether s has the form of a technical id. What has it is never read as a name.
func IsUUID(s string) bool { return uuidForm.MatchString(s) }

// Repositories are repositories that releases named, by their id.
type Repositories map[string]ListKnownRepositoriesRow

// Repositories are the repositories with these ids, under their present names. An id from before the
// git host had ids is the repository's name.
func (q *Queries) Repositories(ctx context.Context, ids ...*string) (Repositories, error) {
	var asked []string
	for _, id := range ids {
		if id != nil && *id != "" {
			asked = append(asked, *id)
		}
	}
	slices.Sort(asked)
	if asked = slices.Compact(asked); len(asked) == 0 {
		return nil, nil
	}
	rows, err := q.ListKnownRepositories(ctx, asked)
	if err != nil {
		return nil, err
	}
	out := make(Repositories, len(rows))
	for _, r := range rows {
		if r.Name == "" && !IsUUID(r.ID) {
			r.Name = r.ID
		}
		out[r.ID] = r
	}
	return out, nil
}

// RepositoriesNamed are the repositories that have this name now, in whichever project. One that had
// it before a rename is not among them.
func (q *Queries) RepositoriesNamed(ctx context.Context, name string) (Repositories, error) {
	owed, err := q.ListRepoIDsByRepoNameFromOwed(ctx, &name)
	if err != nil {
		return nil, err
	}
	requested, err := q.ListRepoIDsByRepoNameFromRequests(ctx, &name)
	if err != nil {
		return nil, err
	}
	bearers, err := q.Repositories(ctx, slices.Concat(owed, requested, []*string{&name})...)
	if err != nil {
		return nil, err
	}
	maps.DeleteFunc(bearers, func(_ string, r ListKnownRepositoriesRow) bool { return r.Name != name })
	return bearers, nil
}

// NameOf is the present name of the repository id, else the name that was stored with it, else nil.
func (r Repositories) NameOf(id, stored *string) *string {
	if id != nil {
		if known := r[*id]; known.Name != "" {
			return &known.Name
		}
	}
	if stored != nil && *stored != "" {
		return stored
	}
	return nil
}

// ProjectOf is the project of the repository id, by the id or slug that its releases gave: the one
// that was stored with it, else its newest, else "".
func (r Repositories) ProjectOf(id, stored *string) string {
	if stored != nil && *stored != "" {
		return *stored
	}
	if id != nil {
		return r[*id].Project
	}
	return ""
}

// ProjectSlugs is the slug of each project, by its id and by the slug itself. A deleted project is in
// it too.
func (q *Queries) ProjectSlugs(ctx context.Context) (map[string]string, error) {
	rows, err := q.ListProjects(ctx)
	if err != nil {
		return nil, err
	}
	out := make(map[string]string, 2*len(rows))
	for _, r := range rows {
		out[r.ProjectID], out[r.Slug] = r.Slug, r.Slug
	}
	return out, nil
}
