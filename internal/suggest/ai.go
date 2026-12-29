package suggest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"sort"
	"strings"
	"time"
)

const (
	DefaultAIBaseURL = "https://api.openai.com/v1"
	DefaultAIModel   = "gpt-4o-mini"
)

type aiOperationInput struct {
	OperationID        string         `json:"operationId"`
	Method             string         `json:"method"`
	Path               string         `json:"path"`
	Summary            string         `json:"summary,omitempty"`
	Description        string         `json:"description,omitempty"`
	Declared2xx        []int          `json:"declared2xx"`
	PathParams         []string       `json:"pathParams,omitempty"`
	ResponseProperties []aiPropInput  `json:"responseProperties,omitempty"`
	RequestProperties  []aiPropInput  `json:"requestProperties,omitempty"`
	Baseline           aiEventMapping `json:"baseline"`
}

type aiPropInput struct {
	Name     string `json:"name"`
	Type     string `json:"type"`
	Format   string `json:"format,omitempty"`
	Required bool   `json:"required"`
}

type aiEventMapping struct {
	OperationID string         `json:"operationId"`
	On          int            `json:"on"`
	Topic       string         `json:"topic"`
	Type        string         `json:"type"`
	Key         string         `json:"key"`
	Value       map[string]any `json:"value"`
}

type aiResponseEnvelope struct {
	Suggestions []aiEventMapping `json:"suggestions"`
}

type chatCompletionRequest struct {
	Model       string        `json:"model"`
	Temperature float64       `json:"temperature"`
	Messages    []chatMessage `json:"messages"`
}

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type chatCompletionResponse struct {
	Choices []struct {
		Message chatMessage `json:"message"`
	} `json:"choices"`
	Error *struct {
		Message string `json:"message"`
	} `json:"error,omitempty"`
}

func resolveAIConfig(opts Options) (baseURL, model, apiKey string, err error) {
	baseURL = strings.TrimSpace(opts.AIBaseURL)
	if baseURL == "" {
		baseURL = strings.TrimSpace(os.Getenv("HOK_AI_BASE_URL"))
	}
	if baseURL == "" {
		baseURL = DefaultAIBaseURL
	}
	baseURL = strings.TrimRight(baseURL, "/")

	model = strings.TrimSpace(opts.AIModel)
	if model == "" {
		model = strings.TrimSpace(os.Getenv("HOK_AI_MODEL"))
	}
	if model == "" {
		model = DefaultAIModel
	}

	apiKey = strings.TrimSpace(opts.AIAPIKey)
	for _, envName := range []string{"HOK_AI_API_KEY", "OPENAI_API_KEY", "ANTHROPIC_API_KEY"} {
		if apiKey != "" {
			break
		}
		apiKey = strings.TrimSpace(os.Getenv(envName))
	}
	if apiKey == "" && baseURL == DefaultAIBaseURL {
		return "", "", "", errors.New("no AI API key configured (set HOK_AI_API_KEY, OPENAI_API_KEY, or ANTHROPIC_API_KEY)")
	}
	return baseURL, model, apiKey, nil
}

func refineWithAI(ctx context.Context, opts Options, service string, candidates []opCandidate) ([]Suggestion, error) {
	baseURL, model, apiKey, err := resolveAIConfig(opts)
	if err != nil {
		return nil, err
	}

	inputs := make([]aiOperationInput, 0, len(candidates))
	for _, c := range candidates {
		inputs = append(inputs, aiOperationInput{
			OperationID:        c.operationID,
			Method:             c.method,
			Path:               c.path,
			Summary:            c.summary,
			Description:        c.description,
			Declared2xx:        c.declared2xx,
			PathParams:         c.pathParams,
			ResponseProperties: toAIProps(c.responseProps),
			RequestProperties:  toAIProps(c.requestProps),
			Baseline: aiEventMapping{
				OperationID: c.operationID,
				On:          c.heuristic.On,
				Topic:       c.heuristic.Topic,
				Type:        c.heuristic.Type,
				Key:         c.heuristic.Key,
				Value:       c.heuristic.Value,
			},
		})
	}

	promptPayload, err := json.Marshal(map[string]any{
		"service":    service,
		"operations": inputs,
	})
	if err != nil {
		return nil, err
	}

	sysPrompt := `You refine OpenAPI x-conduktor-event mappings for http-over-kafka.
Return ONLY valid JSON matching:
{"suggestions":[{"operationId":"...","on":201,"topic":"...","type":"...","key":"$.response.body.id","value":{"id":"$.response.body.id"}}]}
Strict rules:
1. "on" MUST be an integer status code present in the operation's declared2xx list.
2. "topic" MUST be a valid Kafka topic name and MUST NOT start with "http.".
3. "type" MUST be a clean past-tense PascalCase domain event identifier matching ^[A-Za-z][A-Za-z0-9_.]*$ (e.g. OrderCreated, PaymentCaptured, ChargeRefunded).
4. "key" and leaf expressions in "value" MUST use valid expressions: $.response.body.<field>, $.request.body.<field>, $.request.pathParams.<param>, $.request.query.<param>, or $.response.headers.<lowercase-header>.
5. "value" MUST be a JSON object (no array templates) and MUST NEVER include sensitive fields (password, secret, token, apiKey, cvv, cardNumber, ssn, authorization, cookie, credentials).`

	reqBody, err := json.Marshal(chatCompletionRequest{
		Model:       model,
		Temperature: 0,
		Messages: []chatMessage{
			{Role: "system", Content: sysPrompt},
			{Role: "user", Content: string(promptPayload)},
		},
	})
	if err != nil {
		return nil, err
	}

	client := opts.HTTPClient
	if client == nil {
		client = &http.Client{Timeout: 30 * time.Second}
	}
	reqCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	req, err := http.NewRequestWithContext(reqCtx, http.MethodPost, baseURL+"/chat/completions", bytes.NewReader(reqBody))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	if apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+apiKey)
	}

	resp, err := client.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	rawResp, err := io.ReadAll(io.LimitReader(resp.Body, 4<<20))
	if err != nil {
		return nil, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("chat completions HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(rawResp)))
	}

	var completion chatCompletionResponse
	if err := json.Unmarshal(rawResp, &completion); err != nil {
		return nil, fmt.Errorf("decode completion response: %w", err)
	}
	if completion.Error != nil && completion.Error.Message != "" {
		return nil, errors.New(completion.Error.Message)
	}
	if len(completion.Choices) == 0 {
		return nil, errors.New("chat completions returned zero choices")
	}

	content := stripMarkdownCodeFence(completion.Choices[0].Message.Content)
	var parsed aiResponseEnvelope
	if err := json.Unmarshal([]byte(content), &parsed); err != nil {
		return nil, fmt.Errorf("decode AI suggestions JSON: %w", err)
	}
	if len(parsed.Suggestions) == 0 {
		return nil, errors.New("AI returned empty suggestions list")
	}

	byOp := make(map[string]aiEventMapping, len(parsed.Suggestions))
	for _, s := range parsed.Suggestions {
		byOp[s.OperationID] = s
	}

	out := make([]Suggestion, 0, len(candidates))
	appliedCount := 0
	for _, c := range candidates {
		aiMap, ok := byOp[c.operationID]
		if !ok {
			out = append(out, c.heuristic)
			continue
		}
		scrubbedVal, fields := scrubAIValue(aiMap.Value)
		if len(scrubbedVal) == 0 || exprTouchesSensitive(aiMap.Key) {
			return nil, fmt.Errorf("operation %q: AI suggestion empty after sensitive field scrubbing", c.operationID)
		}
		appliedCount++
		out = append(out, Suggestion{
			Method:               c.method,
			Path:                 c.path,
			OperationID:          c.operationID,
			GeneratedOperationID: c.generatedOperationID,
			On:                   aiMap.On,
			Topic:                aiMap.Topic,
			Type:                 aiMap.Type,
			Key:                  aiMap.Key,
			Fields:               fields,
			Value:                scrubbedVal,
			Source:               "ai",
		})
	}
	if appliedCount == 0 {
		return nil, errors.New("AI response matched none of the candidate operationIds")
	}
	return out, nil
}

func toAIProps(props []propInfo) []aiPropInput {
	if len(props) == 0 {
		return nil
	}
	out := make([]aiPropInput, 0, len(props))
	for _, p := range props {
		out = append(out, aiPropInput{
			Name:     p.Name,
			Type:     p.Type,
			Format:   p.Format,
			Required: p.Required,
		})
	}
	return out
}

func stripMarkdownCodeFence(s string) string {
	s = strings.TrimSpace(s)
	if strings.HasPrefix(s, "```") {
		if nl := strings.IndexByte(s, '\n'); nl >= 0 {
			s = s[nl+1:]
		}
		if end := strings.LastIndex(s, "```"); end >= 0 {
			s = s[:end]
		}
	}
	return strings.TrimSpace(s)
}

func scrubAIValue(m map[string]any) (map[string]any, []ValueField) {
	if len(m) == 0 {
		return nil, nil
	}
	clean := map[string]any{}
	var keys []string
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var fields []ValueField
	allFlatStrings := true
	for _, k := range keys {
		if IsSensitiveField(k, nil) {
			continue
		}
		v := m[k]
		switch x := v.(type) {
		case string:
			if exprTouchesSensitive(x) {
				continue
			}
			clean[k] = x
			fields = append(fields, ValueField{Name: k, Expr: x})
		case map[string]any:
			allFlatStrings = false
			sub, _ := scrubAIValue(x)
			if len(sub) > 0 {
				clean[k] = sub
			}
		default:
			allFlatStrings = false
			clean[k] = x
		}
	}
	if !allFlatStrings {
		fields = nil
	}
	return clean, fields
}

func exprTouchesSensitive(s string) bool {
	if !strings.HasPrefix(s, "$.") {
		return false
	}
	for part := range strings.SplitSeq(s[2:], ".") {
		if idx := strings.IndexByte(part, '['); idx >= 0 {
			part = part[:idx]
		}
		if part == "request" || part == "response" || part == "body" || part == "pathParams" || part == "query" || part == "headers" {
			continue
		}
		if IsSensitiveField(part, nil) {
			return true
		}
	}
	return false
}
