// Command keygen prints a fresh Ed25519 key pair for one role in the env
// format read by identity.SignerFromEnv and identity.TrustedKeysFromEnv.
// The first line goes only to processes of that role; the second to the
// processes that read its messages.
package main

import (
	"flag"
	"fmt"
	"log"
	"os"

	"github.com/conduktor/http-over-kafka/internal/identity"
)

func main() {
	role := flag.String("role", "", "gateway (signs commands) or bridge (signs responses and results)")
	kid := flag.String("kid", "", "key id, used for rotation (default: <role>-1)")
	service := flag.String("service", "", "optional service scope for trusted bridge keys (<service>@<kid>:<pub>)")
	flag.Parse()
	r := identity.Role(*role)
	if *kid == "" {
		*kid = *role + "-1"
	}
	signing, trusted, err := identity.Generate(*kid)
	if err != nil {
		log.Fatal(err)
	}
	if *service != "" {
		if r != identity.RoleBridge {
			log.Fatal("-service scoping applies only to -role bridge")
		}
		trusted = *service + "@" + trusted
	}
	if _, err := identity.ParseTrustedKeys(r, trusted); err != nil {
		log.Fatal(err)
	}
	fmt.Printf("%s=%s\n%s=%s\n", identity.SigningKeyEnv(r), signing, identity.TrustedKeysEnv(r), trusted)
	if r == identity.RoleBridge && *service == "" {
		fmt.Fprintf(os.Stderr, "# Hint: scope a bridge key to one service with -service <name> or %s=<service>@%s\n",
			identity.TrustedKeysEnv(r), trusted)
	}
}
