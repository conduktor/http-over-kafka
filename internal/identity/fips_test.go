package identity_test

import (
	"crypto/fips140"
	"os"
	"os/exec"
	"testing"

	"github.com/conduktor/http-over-kafka/internal/identity"
)

// TestEd25519UnderNativeGoFIPS140 verifies that role-separated Ed25519 key
// generation, signing, and verification operate cleanly when Go's native
// FIPS 140-3 cryptographic module (GODEBUG=fips140=on) is active, as required
// on regulated OpenShift and government Kubernetes clusters.
func TestEd25519UnderNativeGoFIPS140(t *testing.T) {
	if os.Getenv("HOK_TEST_FIPS_SUBPROC") == "1" {
		if !fips140.Enabled() {
			t.Fatal("expected crypto/fips140.Enabled() == true under GODEBUG=fips140=on")
		}
		privEnv, pubEnv, err := identity.Generate("fips-gw-1")
		if err != nil {
			t.Fatalf("Generate under FIPS 140-3: %v", err)
		}
		t.Setenv(identity.SigningKeyEnv(identity.RoleGateway), privEnv)
		signer, err := identity.SignerFromEnv(identity.RoleGateway)
		if err != nil {
			t.Fatalf("ParseSigningKey: %v", err)
		}
		trusted, err := identity.ParseTrustedKeys(identity.RoleGateway, pubEnv)
		if err != nil {
			t.Fatalf("ParseTrustedKeys: %v", err)
		}
		payload := []byte(`{"requestId":"01K7FIPS","service":"orders"}`)
		sig := signer.Sign("http-over-kafka/command/v1", payload)
		if err := trusted.ForService("orders").Verify(signer.KeyID(), "http-over-kafka/command/v1", payload, sig); err != nil {
			t.Fatalf("Verify under FIPS 140-3: %v", err)
		}
		return
	}

	cmd := exec.Command(os.Args[0], "-test.run=^TestEd25519UnderNativeGoFIPS140$")
	cmd.Env = append(os.Environ(), "GODEBUG=fips140=on", "HOK_TEST_FIPS_SUBPROC=1")
	out, err := cmd.CombinedOutput()
	if err != nil {
		t.Fatalf("FIPS 140-3 subprocess failed: %v\n%s", err, out)
	}
}
