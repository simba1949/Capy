package capyplugin

import (
	"bytes"
	"encoding/json"
	"strings"
	"testing"
)

func TestCredentialPlaceholderAndServe(t *testing.T) {
	if got := CredentialPlaceholder("openai_default"); got != "{{capy:cred:openai_default}}" {
		t.Fatalf("unexpected placeholder: %s", got)
	}

	input := strings.Join([]string{
		`{"jsonrpc":"2.0","id":1,"method":"sys/ping","params":{}}`,
		`{"jsonrpc":"2.0","id":2,"method":"router/rank","params":{"requested_model":"capy/auto"}}`,
		"",
	}, "\n")
	var out bytes.Buffer
	err := Serve(strings.NewReader(input), &out, func(req Request) (any, error) {
		return map[string]any{"echo": req.Method}, nil
	})
	if err != nil {
		t.Fatalf("Serve failed: %v", err)
	}

	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 {
		t.Fatalf("expected 2 responses, got %d: %s", len(lines), out.String())
	}

	var pingResp Response
	if err := json.Unmarshal([]byte(lines[0]), &pingResp); err != nil {
		t.Fatalf("invalid ping response: %v", err)
	}
	pingMap := pingResp.Result.(map[string]any)
	if pingMap["status"] != "ok" {
		t.Fatalf("unexpected ping status: %v", pingMap)
	}

	var rankResp Response
	if err := json.Unmarshal([]byte(lines[1]), &rankResp); err != nil {
		t.Fatalf("invalid rank response: %v", err)
	}
	rankMap := rankResp.Result.(map[string]any)
	if rankMap["echo"] != "router/rank" {
		t.Fatalf("unexpected echo: %v", rankMap)
	}
}
