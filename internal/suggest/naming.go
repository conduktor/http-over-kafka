// Package suggest inspects OpenAPI 3.0 contracts and proposes valid,
// schema-aware x-conduktor-event mappings for HTTP mutations.
package suggest

import (
	"net/http"
	"path/filepath"
	"regexp"
	"strings"
	"unicode"

	"github.com/conduktor/http-over-kafka/internal/wire"
	"github.com/getkin/kin-openapi/openapi3"
	"gopkg.in/yaml.v3"
)

var (
	versionSegRe = regexp.MustCompile(`^v[0-9]+(?:alpha|beta|rc)?[0-9]*$`)
	nonSlugRe    = regexp.MustCompile(`[^a-z0-9]+`)
)

// pathNoiseSegments are API prefix segments that are not domain resource nouns.
var pathNoiseSegments = map[string]bool{
	"api": true, "apis": true, "rest": true, "public": true,
	"internal": true, "private": true, "external": true, "svc": true,
}

// verbPastTense maps common API action verbs to their past-tense PascalCase form.
var verbPastTense = map[string]string{
	"create":     "Created",
	"post":       "Created",
	"new":        "Created",
	"make":       "Made",
	"build":      "Built",
	"add":        "Added",
	"insert":     "Inserted",
	"append":     "Appended",
	"register":   "Registered",
	"unregister": "Unregistered",
	"enroll":     "Enrolled",
	"invite":     "Invited",
	"replace":    "Replaced",
	"put":        "Replaced",
	"overwrite":  "Overwritten",
	"upsert":     "Upserted",
	"update":     "Updated",
	"patch":      "Updated",
	"modify":     "Modified",
	"edit":       "Edited",
	"change":     "Changed",
	"amend":      "Amended",
	"revise":     "Revised",
	"rename":     "Renamed",
	"delete":     "Deleted",
	"remove":     "Removed",
	"destroy":    "Destroyed",
	"purge":      "Purged",
	"erase":      "Erased",
	"drop":       "Dropped",
	"capture":    "Captured",
	"authorize":  "Authorized",
	"authorise":  "Authorised",
	"charge":     "Charged",
	"refund":     "Refunded",
	"void":       "Voided",
	"settle":     "Settled",
	"pay":        "Paid",
	"debit":      "Debited",
	"credit":     "Credited",
	"transfer":   "Transferred",
	"withdraw":   "Withdrawn",
	"deposit":    "Deposited",
	"bill":       "Billed",
	"invoice":    "Invoiced",
	"cancel":     "Canceled",
	"abort":      "Aborted",
	"revoke":     "Revoked",
	"expire":     "Expired",
	"submit":     "Submitted",
	"place":      "Placed",
	"commit":     "Committed",
	"emit":       "Emitted",
	"approve":    "Approved",
	"reject":     "Rejected",
	"accept":     "Accepted",
	"deny":       "Denied",
	"confirm":    "Confirmed",
	"verify":     "Verified",
	"validate":   "Validated",
	"start":      "Started",
	"initiate":   "Initiated",
	"stop":       "Stopped",
	"pause":      "Paused",
	"resume":     "Resumed",
	"complete":   "Completed",
	"finish":     "Finished",
	"close":      "Closed",
	"open":       "Opened",
	"reopen":     "Reopened",
	"ship":       "Shipped",
	"deliver":    "Delivered",
	"dispatch":   "Dispatched",
	"fulfill":    "Fulfilled",
	"return":     "Returned",
	"publish":    "Published",
	"unpublish":  "Unpublished",
	"archive":    "Archived",
	"unarchive":  "Unarchived",
	"restore":    "Restored",
	"enable":     "Enabled",
	"disable":    "Disabled",
	"activate":   "Activated",
	"deactivate": "Deactivated",
	"suspend":    "Suspended",
	"lock":       "Locked",
	"unlock":     "Unlocked",
	"assign":     "Assigned",
	"unassign":   "Unassigned",
	"attach":     "Attached",
	"detach":     "Detached",
	"link":       "Linked",
	"unlink":     "Unlinked",
	"bind":       "Bound",
	"unbind":     "Unbound",
	"set":        "Set",
	"reset":      "Reset",
	"clear":      "Cleared",
	"sync":       "Synced",
	"refresh":    "Refreshed",
	"rotate":     "Rotated",
	"send":       "Sent",
	"resend":     "Resent",
	"notify":     "Notified",
	"trigger":    "Triggered",
	"schedule":   "Scheduled",
	"run":        "Ran",
	"execute":    "Executed",
	"process":    "Processed",
	"issue":      "Issued",
	"mint":       "Minted",
	"import":     "Imported",
	"export":     "Exported",
	"upload":     "Uploaded",
	"merge":      "Merged",
	"split":      "Split",
	"clone":      "Cloned",
	"retry":      "Retried",
	"claim":      "Claimed",
	"release":    "Released",
	"reserve":    "Reserved",
	"allocate":   "Allocated",
	"checkout":   "CheckedOut",
}

var irregularSingulars = map[string]string{
	"statuses":   "status",
	"aliases":    "alias",
	"bonuses":    "bonus",
	"campuses":   "campus",
	"buses":      "bus",
	"caches":     "cache",
	"niches":     "niche",
	"indices":    "index",
	"indexes":    "index",
	"vertices":   "vertex",
	"matrices":   "matrix",
	"analyses":   "analysis",
	"bases":      "basis",
	"criteria":   "criterion",
	"people":     "person",
	"children":   "child",
	"men":        "man",
	"women":      "woman",
	"series":     "series",
	"species":    "species",
	"news":       "news",
	"data":       "data",
	"media":      "media",
	"cookies":    "cookie",
	"movies":     "movie",
	"currencies": "currency",
	"categories": "category",
	"entries":    "entry",
	"policies":   "policy",
	"companies":  "company",
	"deliveries": "delivery",
	"entities":   "entity",
	"activities": "activity",
	"properties": "property",
	"histories":  "history",
	"identities": "identity",
}

// sensitiveExactWords are matched against individual identifier tokens so short
// tokens like "pin" or "pan" never false-positive on "shipping" or "company".
var sensitiveExactWords = map[string]bool{
	"password":      true,
	"passwd":        true,
	"passphrase":    true,
	"pwd":           true,
	"secret":        true,
	"secrets":       true,
	"token":         true,
	"tokens":        true,
	"cvv":           true,
	"cvc":           true,
	"csc":           true,
	"ssn":           true,
	"pin":           true,
	"pan":           true,
	"cookie":        true,
	"cookies":       true,
	"credential":    true,
	"credentials":   true,
	"authorization": true,
	"jwt":           true,
}

// sensitiveSubstrings are matched against the normalized lowercase identifier
// with separators stripped.
var sensitiveSubstrings = []string{
	"password",
	"passwd",
	"passphrase",
	"secret",
	"apikey",
	"accesstoken",
	"refreshtoken",
	"idtoken",
	"authtoken",
	"bearertoken",
	"sessiontoken",
	"privatekey",
	"signingkey",
	"cardnumber",
	"creditcard",
	"debitcard",
	"securitycode",
	"socialsecurity",
	"authorization",
	"setcookie",
	"clientsecret",
}

// InferServiceName derives a valid wire service name (^[a-z][a-z0-9-]{0,47}$)
// from an OpenAPI filename or document info.title.
func InferServiceName(filename string, raw []byte) string {
	if filename != "" && filename != "-" {
		base := filepath.Base(filename)
		lower := strings.ToLower(base)
		for _, ext := range []string{
			".openapi.yaml", ".openapi.yml", ".openapi.json",
			".swagger.yaml", ".swagger.yml", ".swagger.json",
			"-openapi.yaml", "-openapi.yml", "-openapi.json",
			"_openapi.yaml", "_openapi.yml", "_openapi.json",
			".yaml", ".yml", ".json",
		} {
			if strings.HasSuffix(lower, ext) {
				base = base[:len(base)-len(ext)]
				break
			}
		}
		if s := slugifyServiceName(base); s != "" {
			return s
		}
	}
	if len(raw) > 0 {
		var header struct {
			Info struct {
				Title string `yaml:"title"`
			} `yaml:"info"`
		}
		if err := yaml.Unmarshal(raw, &header); err == nil && header.Info.Title != "" {
			if s := slugifyServiceName(header.Info.Title); s != "" {
				return s
			}
		}
	}
	return "service"
}

func slugifyServiceName(raw string) string {
	words := splitWords(raw)
	if len(words) == 0 {
		return ""
	}
	s := strings.ToLower(strings.Join(words, "-"))
	s = nonSlugRe.ReplaceAllString(s, "-")
	s = strings.Trim(s, "-")
	if s == "" {
		return ""
	}
	if s[0] < 'a' || s[0] > 'z' {
		s = "svc-" + s
	}
	if len(s) > 48 {
		s = strings.TrimRight(s[:48], "-")
	}
	if wire.ValidateName("service", s) != nil {
		return ""
	}
	return s
}

// IsSensitiveField reports whether a schema property name or format looks like
// a secret, credential, payment card secret, or sensitive personal identifier
// that must be excluded from suggested event payloads.
func IsSensitiveField(name string, schema *openapi3.Schema) bool {
	if schema != nil && strings.EqualFold(schema.Format, "password") {
		return true
	}
	words := splitWords(name)
	for _, w := range words {
		if sensitiveExactWords[strings.ToLower(w)] {
			return true
		}
	}
	norm := strings.ToLower(strings.Join(words, ""))
	for _, sub := range sensitiveSubstrings {
		if strings.Contains(norm, sub) {
			return true
		}
	}
	return false
}

// InferOperationID builds a deterministic camelCase operationId for a mutation
// when an OpenAPI operation omits one (e.g. POST /orders -> createOrder).
func InferOperationID(method, pathTemplate string, used map[string]bool) string {
	verb, nouns := analyzePathAction(method, pathTemplate)
	var b strings.Builder
	b.WriteString(strings.ToLower(verb))
	for _, n := range nouns {
		b.WriteString(pascalWord(n))
	}
	base := b.String()
	if base == "" {
		base = strings.ToLower(method) + "Resource"
	}
	return uniqueName(base, used)
}

// InferEventType derives a past-tense PascalCase domain event name
// (e.g. OrderCreated, ChargeCreated, PaymentCaptured, OrderReplaced, OrderDeleted).
func InferEventType(method, pathTemplate, operationID string, used map[string]bool) string {
	pathVerb, pathNouns := analyzePathAction(method, pathTemplate)
	pathNounPascal := joinPascal(pathNouns)
	if pathNounPascal == "" {
		pathNounPascal = "Resource"
	}

	var verb, nounPascal string
	opWords := stripNoiseTokens(splitWords(operationID))
	if len(opWords) > 0 {
		firstLower := strings.ToLower(opWords[0])
		lastLower := strings.ToLower(opWords[len(opWords)-1])
		switch {
		case isKnownVerb(firstLower):
			verb = firstLower
			if len(opWords) > 1 {
				nounPascal = singularizeWordsPascal(opWords[1:])
			} else {
				nounPascal = pathNounPascal
			}
		case len(opWords) > 1 && isKnownVerb(lastLower):
			verb = lastLower
			nounPascal = singularizeWordsPascal(opWords[:len(opWords)-1])
		case len(opWords) > 1 && looksPastTense(lastLower):
			// Already formatted like OrderCreated or PaymentCaptured.
			cand := joinPascal(opWords)
			return uniqueName(sanitizeEventType(cand), used)
		default:
			verb = pathVerb
			nounPascal = singularizeWordsPascal(opWords)
		}
	} else {
		verb = pathVerb
		nounPascal = pathNounPascal
	}

	if nounPascal == "" {
		nounPascal = pathNounPascal
	}
	past := toPastTense(verb, method)
	return uniqueName(sanitizeEventType(nounPascal+past), used)
}

func analyzePathAction(method, pathTemplate string) (verb string, singularNouns []string) {
	type part struct {
		literal string
		isParam bool
	}
	var parts []part
	for seg := range strings.SplitSeq(strings.TrimPrefix(pathTemplate, "/"), "/") {
		if seg == "" {
			continue
		}
		if strings.HasPrefix(seg, "{") && strings.HasSuffix(seg, "}") {
			parts = append(parts, part{isParam: true})
			continue
		}
		low := strings.ToLower(seg)
		if pathNoiseSegments[low] || versionSegRe.MatchString(low) {
			continue
		}
		parts = append(parts, part{literal: seg})
	}

	verb = defaultVerbForMethod(method)
	if len(parts) == 0 {
		return verb, []string{"Resource"}
	}

	// Sub-resource action pattern: /payments/{id}/capture or /orders/cancel
	last := parts[len(parts)-1]
	if !last.isParam && len(parts) >= 2 {
		lastWords := splitWords(last.literal)
		if len(lastWords) == 1 {
			lw := strings.ToLower(lastWords[0])
			if isActionSubresourceVerb(lw) && (method == http.MethodPost || method == http.MethodPut || method == http.MethodPatch) {
				verb = lw
				parts = parts[:len(parts)-1]
			}
		}
	}

	var literals []string
	for _, p := range parts {
		if !p.isParam && p.literal != "" {
			literals = append(literals, p.literal)
		}
	}
	if len(literals) == 0 {
		return verb, []string{"Resource"}
	}
	// Keep up to the last two domain nouns so deeply nested paths remain concise
	// (e.g. /orgs/{orgId}/orders/{orderId}/items -> OrderItem).
	if len(literals) > 2 {
		literals = literals[len(literals)-2:]
	}
	for _, lit := range literals {
		ws := splitWords(lit)
		for i, w := range ws {
			if i == len(ws)-1 {
				singularNouns = append(singularNouns, singularize(w))
			} else {
				singularNouns = append(singularNouns, w)
			}
		}
	}
	return verb, singularNouns
}

// primaryResourceNoun returns the lowercase singular primary resource name for
// key matching (e.g. "/charges" -> "charge", "/orders/{orderId}" -> "order").
func primaryResourceNoun(pathTemplate string) string {
	_, nouns := analyzePathAction(http.MethodPost, pathTemplate)
	if len(nouns) == 0 {
		return ""
	}
	return strings.ToLower(nouns[len(nouns)-1])
}

func defaultVerbForMethod(method string) string {
	switch strings.ToUpper(method) {
	case http.MethodPost:
		return "create"
	case http.MethodPut:
		return "replace"
	case http.MethodPatch:
		return "update"
	case http.MethodDelete:
		return "delete"
	default:
		return "process"
	}
}

func isKnownVerb(w string) bool {
	_, ok := verbPastTense[strings.ToLower(w)]
	return ok
}

func isActionSubresourceVerb(w string) bool {
	switch w {
	case "create", "post", "put", "patch", "delete", "new", "make", "add":
		return false
	}
	return isKnownVerb(w)
}

func toPastTense(verb, method string) string {
	v := strings.ToLower(verb)
	if past, ok := verbPastTense[v]; ok {
		return past
	}
	if v == "" {
		return verbPastTense[defaultVerbForMethod(method)]
	}
	if strings.HasSuffix(v, "e") {
		return pascalWord(v + "d")
	}
	if len(v) > 2 && strings.HasSuffix(v, "y") && !isVowel(rune(v[len(v)-2])) {
		return pascalWord(v[:len(v)-1] + "ied")
	}
	return pascalWord(v + "ed")
}

func looksPastTense(w string) bool {
	for _, past := range verbPastTense {
		if strings.EqualFold(w, past) {
			return true
		}
	}
	return len(w) > 4 && strings.HasSuffix(w, "ed")
}

func isVowel(r rune) bool {
	switch unicode.ToLower(r) {
	case 'a', 'e', 'i', 'o', 'u':
		return true
	}
	return false
}

func singularize(word string) string {
	low := strings.ToLower(word)
	if s, ok := irregularSingulars[low]; ok {
		return s
	}
	if len(low) <= 3 {
		return low
	}
	if strings.HasSuffix(low, "ss") || strings.HasSuffix(low, "us") || strings.HasSuffix(low, "is") {
		return low
	}
	if strings.HasSuffix(low, "ies") && !isVowel(rune(low[len(low)-4])) {
		return low[:len(low)-3] + "y"
	}
	for _, suf := range []string{"sses", "xes", "zes", "ches", "shes"} {
		if strings.HasSuffix(low, suf) {
			return low[:len(low)-2]
		}
	}
	if strings.HasSuffix(low, "s") {
		return low[:len(low)-1]
	}
	return low
}

func singularizeWordsPascal(words []string) string {
	if len(words) == 0 {
		return ""
	}
	out := make([]string, len(words))
	for i, w := range words {
		if i == len(words)-1 {
			out[i] = pascalWord(singularize(w))
		} else {
			out[i] = pascalWord(w)
		}
	}
	return strings.Join(out, "")
}

func stripNoiseTokens(words []string) []string {
	for len(words) > 1 {
		low := strings.ToLower(words[0])
		if pathNoiseSegments[low] || versionSegRe.MatchString(low) {
			words = words[1:]
			continue
		}
		break
	}
	return words
}

// splitWords splits camelCase, PascalCase, ACRONYMCase, snake_case, and
// kebab-case identifiers into word tokens.
func splitWords(s string) []string {
	var out []string
	var cur []rune
	flush := func() {
		if len(cur) > 0 {
			out = append(out, string(cur))
			cur = nil
		}
	}
	runes := []rune(s)
	for i, r := range runes {
		if !unicode.IsLetter(r) && !unicode.IsDigit(r) {
			flush()
			continue
		}
		if len(cur) > 0 {
			prev := runes[i-1]
			switch {
			case unicode.IsLower(prev) && unicode.IsUpper(r):
				flush()
			case unicode.IsDigit(prev) && unicode.IsLetter(r) && !(prev == 'v' || prev == 'V'):
				// Keep "v1" together, split "2Orders"
				if len(cur) > 1 || (cur[0] != 'v' && cur[0] != 'V') {
					flush()
				}
			case unicode.IsUpper(prev) && unicode.IsUpper(r) && i+1 < len(runes) && unicode.IsLower(runes[i+1]):
				// e.g. "HTTPOrder" -> "HTTP", "Order"
				flush()
			}
		}
		cur = append(cur, r)
	}
	flush()
	return out
}

func pascalWord(w string) string {
	if w == "" {
		return ""
	}
	runes := []rune(strings.ToLower(w))
	runes[0] = unicode.ToUpper(runes[0])
	return string(runes)
}

func joinPascal(words []string) string {
	var b strings.Builder
	for _, w := range words {
		b.WriteString(pascalWord(w))
	}
	return b.String()
}

func sanitizeEventType(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') || r == '_' || r == '.' {
			if b.Len() == 0 && !((r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z')) {
				continue
			}
			b.WriteRune(r)
		}
	}
	if b.Len() == 0 {
		return "ResourceChanged"
	}
	return b.String()
}

func uniqueName(base string, used map[string]bool) string {
	if used == nil {
		return base
	}
	if !used[base] {
		used[base] = true
		return base
	}
	for i := 2; ; i++ {
		cand := base + strconvItoa(i)
		if !used[cand] {
			used[cand] = true
			return cand
		}
	}
}

func strconvItoa(n int) string {
	if n == 0 {
		return "0"
	}
	var digits [20]byte
	i := len(digits)
	for n > 0 {
		i--
		digits[i] = byte('0' + n%10)
		n /= 10
	}
	return string(digits[i:])
}
