package publicingress

import (
	"strings"
	"testing"
)

func TestTheNamesOfTheTarget(t *testing.T) {
	s := &Service{Domain: "example.org"}
	if got := strings.Join([]string{s.Target("host-1"), s.Target("")}, " "); got != "public.host-1.nodes.example.org node.example.org" {
		t.Error(got)
	}
}
