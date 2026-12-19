// Package capyplugin provides a zero-dependency Go SDK for Capy JSON-RPC 2.0 stdio plugins.
// Schema source of truth: ../openrpc.json
package capyplugin

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
)

type Request struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      any             `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type RPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type Response struct {
	JSONRPC string    `json:"jsonrpc"`
	ID      any       `json:"id"`
	Result  any       `json:"result,omitempty"`
	Error   *RPCError `json:"error,omitempty"`
}

func CredentialPlaceholder(credID string) string {
	return fmt.Sprintf("{{capy:cred:%s}}", credID)
}

func RunStdioPlugin(handler func(req Request) (any, error)) error {
	return Serve(os.Stdin, os.Stdout, handler)
}

func Serve(r io.Reader, w io.Writer, handler func(req Request) (any, error)) error {
	scanner := bufio.NewScanner(r)
	scanner.Buffer(make([]byte, 0, 64*1024), 16*1024*1024)
	enc := json.NewEncoder(w)

	for scanner.Scan() {
		line := scanner.Bytes()
		if len(line) == 0 {
			continue
		}
		var req Request
		if err := json.Unmarshal(line, &req); err != nil {
			_ = enc.Encode(Response{JSONRPC: "2.0", ID: nil, Error: &RPCError{Code: -32700, Message: err.Error()}})
			continue
		}
		if req.Method == "sys/ping" {
			_ = enc.Encode(Response{JSONRPC: "2.0", ID: req.ID, Result: map[string]any{"status": "ok", "pid": os.Getpid()}})
			continue
		}
		result, err := handler(req)
		if err != nil {
			_ = enc.Encode(Response{JSONRPC: "2.0", ID: req.ID, Error: &RPCError{Code: -32000, Message: err.Error()}})
			continue
		}
		_ = enc.Encode(Response{JSONRPC: "2.0", ID: req.ID, Result: result})
	}
	return scanner.Err()
}
