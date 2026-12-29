package resources

import (
	"encoding/base64"
	"strings"
	"testing"
)

// The example of RFC 7677, whose proof and server signature were made with this salt and these iterations.
func TestTheVerifierIsTheOneOfTheStandard(t *testing.T) {
	salt, err := base64.StdEncoding.DecodeString("W22ZaJ0SNY7soEsUEjb6gQ==")
	if err != nil {
		t.Fatal(err)
	}
	got, err := scramVerifierWith("pencil", salt, 4096)
	if want := "SCRAM-SHA-256$4096:W22ZaJ0SNY7soEsUEjb6gQ==$WG5d8oPm3OtcPnkdi4Uo7BkeZkBFzpcXkuLmtbsT4qY=:wfPLwcE6nTWhTAmQ7tl2KeoiWGPlZqQxSrmfPwDl2dU="; err != nil || got != want {
		t.Fatalf("%s %v", got, err)
	}
}

func TestAVerifierIsNewEachTimeAndNeverHoldsThePassword(t *testing.T) {
	a, errA := scramVerifier("0123456789abcdef")
	b, errB := scramVerifier("0123456789abcdef")
	if errA != nil || errB != nil || a == b || strings.Contains(a, "0123456789abcdef") {
		t.Fatalf("%s %s %v %v", a, b, errA, errB)
	}
	for _, bad := range []string{"", "pässword", "a\nb"} {
		if _, err := scramVerifier(bad); err == nil || bad != "" && strings.Contains(err.Error(), bad) {
			t.Errorf("%q: %v", bad, err)
		}
	}
}
