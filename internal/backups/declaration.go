// Package backups resolves effective component backup declarations from deployed
// .config/qits/backup[.variant].yml and docs/entities.json across all projects, and issues
// short-lived read-only Postgres roles for qits-orchestrator (qits-6000).
package backups

import (
	"bytes"
	"errors"
	"fmt"
	"io"
	"maps"
	"strings"

	"gopkg.in/yaml.v3"

	"qits.wohlben.eu/qits-deployments-goservice/internal/apigen"
)

// DefaultDailyCopies is the platform default retention when a component or target declares none.
const DefaultDailyCopies int32 = 7

// PathOf returns the declaration file path for the default deployment or a named variant.
func PathOf(variant string) string {
	if variant != "" {
		return ".config/qits/backup." + variant + ".yml"
	}
	return ".config/qits/backup.yml"
}

// Copies is the retention schedule declared in backup.yml.
type Copies struct {
	Daily   *int32 `yaml:"daily"`
	Weekly  *int32 `yaml:"weekly"`
	Monthly *int32 `yaml:"monthly"`
	Yearly  *int32 `yaml:"yearly"`
}

// DefaultCopies returns the platform default retention: 7 daily copies.
func DefaultCopies() Copies {
	d := DefaultDailyCopies
	return Copies{Daily: &d}
}

// ToAPI converts Copies into the OpenAPI schema struct.
func (c Copies) ToAPI() *apigen.BackupCopies {
	out := &apigen.BackupCopies{}
	if c.Daily != nil {
		v := *c.Daily
		out.Daily = &v
	}
	if c.Weekly != nil {
		v := *c.Weekly
		out.Weekly = &v
	}
	if c.Monthly != nil {
		v := *c.Monthly
		out.Monthly = &v
	}
	if c.Yearly != nil {
		v := *c.Yearly
		out.Yearly = &v
	}
	return out
}

// Equal reports whether two Copies values specify the exact same retention units.
func (c Copies) Equal(o Copies) bool {
	return equalInt32Ptr(c.Daily, o.Daily) &&
		equalInt32Ptr(c.Weekly, o.Weekly) &&
		equalInt32Ptr(c.Monthly, o.Monthly) &&
		equalInt32Ptr(c.Yearly, o.Yearly)
}

func equalInt32Ptr(a, b *int32) bool {
	if a == nil || b == nil {
		return a == b
	}
	return *a == *b
}

func (c *Copies) validate(ctx string) error {
	if c == nil {
		return nil
	}
	units := 0
	check := func(name string, v *int32) error {
		if v == nil {
			return nil
		}
		if *v <= 0 {
			return fmt.Errorf("%s: `copies.%s` must be a positive integer", ctx, name)
		}
		units++
		return nil
	}
	for _, pair := range []struct {
		name string
		val  *int32
	}{
		{"daily", c.Daily},
		{"weekly", c.Weekly},
		{"monthly", c.Monthly},
		{"yearly", c.Yearly},
	} {
		if err := check(pair.name, pair.val); err != nil {
			return err
		}
	}
	if units == 0 {
		return fmt.Errorf("%s: `copies` must declare at least one unit (daily, weekly, monthly, yearly)", ctx)
	}
	return nil
}

// TargetPolicy is the declared override for databases or a single named directory.
type TargetPolicy struct {
	Backup *bool   `yaml:"backup"`
	Reason *string `yaml:"reason"`
	Copies *Copies `yaml:"copies"`
}

func (t TargetPolicy) equal(o TargetPolicy) bool {
	if (t.Backup == nil) != (o.Backup == nil) || (t.Backup != nil && *t.Backup != *o.Backup) {
		return false
	}
	if (t.Reason == nil) != (o.Reason == nil) || (t.Reason != nil && *t.Reason != *o.Reason) {
		return false
	}
	if (t.Copies == nil) != (o.Copies == nil) {
		return false
	}
	return t.Copies == nil || t.Copies.Equal(*o.Copies)
}

func (t *TargetPolicy) validate(ctx string) error {
	if t == nil {
		return nil
	}
	backedUp := t.Backup == nil || *t.Backup
	reason := ""
	if t.Reason != nil {
		reason = strings.TrimSpace(*t.Reason)
	}
	if !backedUp {
		if reason == "" {
			return fmt.Errorf("%s: `backup: false` requires a non-empty `reason`", ctx)
		}
		if t.Copies != nil {
			return fmt.Errorf("%s: `copies` cannot be set when `backup: false`", ctx)
		}
		t.Reason = &reason
		return nil
	}
	if t.Reason != nil {
		return fmt.Errorf("%s: `reason` is only allowed when `backup: false`", ctx)
	}
	return t.Copies.validate(ctx)
}

// databasesField accepts either a boolean (`databases: true`) or a TargetPolicy mapping.
type databasesField struct {
	Set    bool
	Policy TargetPolicy
}

func (d *databasesField) UnmarshalYAML(value *yaml.Node) error {
	d.Set = true
	switch value.Kind {
	case yaml.ScalarNode:
		var b bool
		if err := value.Decode(&b); err != nil {
			return fmt.Errorf("`databases` must be a boolean or an object: %w", err)
		}
		d.Policy = TargetPolicy{Backup: &b}
		return nil
	case yaml.MappingNode:
		raw, err := yaml.Marshal(value)
		if err != nil {
			return err
		}
		dec := yaml.NewDecoder(bytes.NewReader(raw))
		dec.KnownFields(true)
		var p TargetPolicy
		if err := dec.Decode(&p); err != nil {
			return err
		}
		d.Policy = p
		return nil
	default:
		return errors.New("`databases` must be a boolean or an object")
	}
}

type rawFile struct {
	Backup    *bool                   `yaml:"backup"`
	Reason    *string                 `yaml:"reason"`
	Copies    *Copies                 `yaml:"copies"`
	Databases databasesField          `yaml:"databases"`
	Files     map[string]TargetPolicy `yaml:"files"`
}

// Declaration is a parsed .config/qits/backup[.variant].yml.
type Declaration struct {
	// Present is true when a backup[.variant].yml file existed.
	Present   bool
	Backup    *bool
	Reason    *string
	Copies    *Copies
	Databases *TargetPolicy
	Files     map[string]TargetPolicy
}

// Parse strictly parses a .config/qits/backup[.variant].yml file.
func Parse(raw, source string) (Declaration, error) {
	fail := func(format string, args ...any) (Declaration, error) {
		return Declaration{}, fmt.Errorf("%s: %s", source, fmt.Sprintf(format, args...))
	}
	dec := yaml.NewDecoder(bytes.NewReader([]byte(raw)))
	dec.KnownFields(true)
	var f rawFile
	if err := dec.Decode(&f); err != nil && !errors.Is(err, io.EOF) {
		return fail("%s", strings.Join(strings.Fields(err.Error()), " "))
	}
	if err := dec.Decode(&yaml.Node{}); !errors.Is(err, io.EOF) {
		return fail("it has more than one document")
	}

	decl := Declaration{
		Present: true,
		Backup:  f.Backup,
		Reason:  f.Reason,
		Copies:  f.Copies,
		Files:   f.Files,
	}
	if f.Databases.Set {
		p := f.Databases.Policy
		decl.Databases = &p
	}

	topBackedUp := decl.Backup == nil || *decl.Backup
	topReason := ""
	if decl.Reason != nil {
		topReason = strings.TrimSpace(*decl.Reason)
	}
	if !topBackedUp {
		if topReason == "" {
			return fail("`backup: false` requires a non-empty `reason`")
		}
		if decl.Copies != nil {
			return fail("`copies` cannot be set when top-level `backup: false`")
		}
		if decl.Databases != nil {
			return fail("`databases` cannot be set when top-level `backup: false`")
		}
		if len(decl.Files) > 0 {
			return fail("`files` cannot be set when top-level `backup: false`")
		}
		decl.Reason = &topReason
		return decl, nil
	}
	if decl.Reason != nil {
		return fail("`reason` is only allowed when `backup: false`")
	}
	if err := decl.Copies.validate(source); err != nil {
		return Declaration{}, err
	}
	if err := decl.Databases.validate(source + ": databases"); err != nil {
		return Declaration{}, err
	}
	for name, fp := range decl.Files {
		if strings.TrimSpace(name) == "" {
			return fail("`files` contains an empty volume name")
		}
		p := fp
		if err := p.validate(source + ": files." + name); err != nil {
			return Declaration{}, err
		}
		decl.Files[name] = p
	}
	return decl, nil
}

// EffectiveTarget is the resolved backup decision for a single database or directory.
type EffectiveTarget struct {
	BackedUp bool
	Copies   *Copies
	Source   apigen.BackupPolicySource
	Reason   *string
}

// ComponentPolicy returns the component-level backedUp, source, and reason.
func (d Declaration) ComponentPolicy() (backedUp bool, source apigen.BackupPolicySource, reason *string) {
	if !d.Present {
		return true, apigen.BackupPolicySourceDefault, nil
	}
	if d.Backup != nil && !*d.Backup {
		r := *d.Reason
		return false, apigen.BackupPolicySourceDeclared, &r
	}
	if d.Backup != nil || d.Copies != nil || d.Databases != nil || len(d.Files) > 0 {
		return true, apigen.BackupPolicySourceDeclared, nil
	}
	return true, apigen.BackupPolicySourceDefault, nil
}

// EffectiveDatabases resolves the backup policy for databases of this component.
func (d Declaration) EffectiveDatabases() EffectiveTarget {
	if d.Present && d.Backup != nil && !*d.Backup {
		r := *d.Reason
		return EffectiveTarget{BackedUp: false, Source: apigen.BackupPolicySourceDeclared, Reason: &r}
	}
	baseCopies := DefaultCopies()
	baseSource := apigen.BackupPolicySourceDefault
	if d.Present && d.Copies != nil {
		baseCopies = *d.Copies
		baseSource = apigen.BackupPolicySourceDeclared
	}
	if d.Databases == nil {
		c := baseCopies
		return EffectiveTarget{BackedUp: true, Copies: &c, Source: baseSource}
	}
	if d.Databases.Backup != nil && !*d.Databases.Backup {
		r := *d.Databases.Reason
		return EffectiveTarget{BackedUp: false, Source: apigen.BackupPolicySourceDeclared, Reason: &r}
	}
	c := baseCopies
	if d.Databases.Copies != nil {
		c = *d.Databases.Copies
	}
	return EffectiveTarget{BackedUp: true, Copies: &c, Source: apigen.BackupPolicySourceDeclared}
}

// EffectiveDirectory resolves the backup policy for one named private volume.
func (d Declaration) EffectiveDirectory(volumeName string) EffectiveTarget {
	if d.Present && d.Backup != nil && !*d.Backup {
		r := *d.Reason
		return EffectiveTarget{BackedUp: false, Source: apigen.BackupPolicySourceDeclared, Reason: &r}
	}
	baseCopies := DefaultCopies()
	baseSource := apigen.BackupPolicySourceDefault
	if d.Present && d.Copies != nil {
		baseCopies = *d.Copies
		baseSource = apigen.BackupPolicySourceDeclared
	}
	fp, ok := d.Files[volumeName]
	if !ok {
		c := baseCopies
		return EffectiveTarget{BackedUp: true, Copies: &c, Source: baseSource}
	}
	if fp.Backup != nil && !*fp.Backup {
		r := *fp.Reason
		return EffectiveTarget{BackedUp: false, Source: apigen.BackupPolicySourceDeclared, Reason: &r}
	}
	c := baseCopies
	if fp.Copies != nil {
		c = *fp.Copies
	}
	return EffectiveTarget{BackedUp: true, Copies: &c, Source: apigen.BackupPolicySourceDeclared}
}

// Equal reports whether two declarations have identical effective meaning.
func (d Declaration) Equal(o Declaration) bool {
	if d.Present != o.Present {
		return false
	}
	if (d.Backup == nil) != (o.Backup == nil) || (d.Backup != nil && *d.Backup != *o.Backup) {
		return false
	}
	if (d.Reason == nil) != (o.Reason == nil) || (d.Reason != nil && *d.Reason != *o.Reason) {
		return false
	}
	if (d.Copies == nil) != (o.Copies == nil) || (d.Copies != nil && !d.Copies.Equal(*o.Copies)) {
		return false
	}
	if (d.Databases == nil) != (o.Databases == nil) || (d.Databases != nil && !d.Databases.equal(*o.Databases)) {
		return false
	}
	return maps.EqualFunc(d.Files, o.Files, func(a, b TargetPolicy) bool { return a.equal(b) })
}
