package store

import "context"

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
