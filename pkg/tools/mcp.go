package tools

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/sipeed/picoclaw/pkg/config"
	"github.com/sipeed/picoclaw/pkg/logger"
)

// mcpClient manages a persistent connection to a single MCP server via Streamable HTTP transport.
type mcpClient struct {
	url         string
	sessionID   string
	sessionLock bool // true once initialized — don't overwrite sessionID after that
	mu          sync.Mutex
	client      *http.Client
	sseClient   *http.Client // no timeout; used for the long-lived GET SSE keepalive
	counter     atomic.Uint64
}

type mcpJSONRPCRequest struct {
	JSONRPC string `json:"jsonrpc"`
	ID      *int   `json:"id,omitempty"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type mcpJSONRPCResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      *int            `json:"id,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *mcpRPCError    `json:"error,omitempty"`
}

type mcpRPCError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

type mcpToolSchema struct {
	Name        string          `json:"name"`
	Description string          `json:"description"`
	InputSchema json.RawMessage `json:"inputSchema"`
}

type mcpToolsListResult struct {
	Tools []mcpToolSchema `json:"tools"`
}

type mcpToolCallResult struct {
	Content []mcpContent `json:"content"`
	IsError bool         `json:"isError,omitempty"`
}

type mcpContent struct {
	Type string `json:"type"`
	Text string `json:"text,omitempty"`
}

// MCPProxyTool implements Tool by forwarding calls to an MCP server tool.
type MCPProxyTool struct {
	name        string
	description string
	parameters  map[string]any
	client      *mcpClient
}

func (t *MCPProxyTool) Name() string               { return t.name }
func (t *MCPProxyTool) Description() string        { return t.description }
func (t *MCPProxyTool) Parameters() map[string]any { return t.parameters }

func (t *MCPProxyTool) Execute(ctx context.Context, args map[string]any) *ToolResult {
	result, err := t.client.callTool(ctx, t.name, args)
	if err != nil {
		return ErrorResult(fmt.Sprintf("MCP tool %q failed: %v", t.name, err))
	}

	var parts []string
	for _, c := range result.Content {
		if c.Text != "" {
			parts = append(parts, c.Text)
		}
	}
	text := strings.Join(parts, "\n")

	if result.IsError {
		return ErrorResult(text)
	}
	return SilentResult(text)
}

func newMCPClient(url string) *mcpClient {
	return &mcpClient{
		url: url,
		client: &http.Client{
			Timeout: 120 * time.Second,
		},
		sseClient: &http.Client{
			Timeout: 0, // no timeout — the GET SSE stream is long-lived
		},
	}
}

func (c *mcpClient) nextID() int {
	return int(c.counter.Add(1))
}

func (c *mcpClient) sendRequest(ctx context.Context, method string, params any, expectResponse bool) (*mcpJSONRPCResponse, error) {
	var id *int
	if expectResponse {
		n := c.nextID()
		id = &n
	}

	req := mcpJSONRPCRequest{
		JSONRPC: "2.0",
		ID:      id,
		Method:  method,
		Params:  params,
	}

	data, err := json.Marshal(req)
	if err != nil {
		return nil, fmt.Errorf("marshal request: %w", err)
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(data))
	if err != nil {
		return nil, fmt.Errorf("create request: %w", err)
	}

	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json, text/event-stream")

	c.mu.Lock()
	sessionID := c.sessionID
	c.mu.Unlock()
	if sessionID != "" {
		httpReq.Header.Set("mcp-session-id", sessionID)
	}

	resp, err := c.client.Do(httpReq)
	if err != nil {
		return nil, fmt.Errorf("HTTP request to %s: %w", c.url, err)
	}
	defer resp.Body.Close()

	if sid := resp.Header.Get("mcp-session-id"); sid != "" {
		c.mu.Lock()
		if !c.sessionLock {
			c.sessionID = sid
		}
		c.mu.Unlock()
	}

	if !expectResponse {
		io.Copy(io.Discard, resp.Body) //nolint:errcheck
		return nil, nil
	}

	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		return nil, fmt.Errorf("MCP server returned HTTP %d: %s", resp.StatusCode, string(body))
	}

	contentType := resp.Header.Get("Content-Type")
	if strings.Contains(contentType, "text/event-stream") {
		return parseMCPSSEResponse(resp.Body, id)
	}

	body, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, fmt.Errorf("read response body: %w", err)
	}

	var rpcResp mcpJSONRPCResponse
	if err := json.Unmarshal(body, &rpcResp); err != nil {
		return nil, fmt.Errorf("parse JSON-RPC response: %w", err)
	}
	return &rpcResp, nil
}

// parseMCPSSEResponse reads an SSE stream and returns the first JSON-RPC response
// whose ID matches the expected ID (or the first response if id is nil).
func parseMCPSSEResponse(body io.Reader, expectedID *int) (*mcpJSONRPCResponse, error) {
	scanner := bufio.NewScanner(body)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)

	var dataLines []string
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			dataLines = append(dataLines, strings.TrimPrefix(line, "data: "))
		} else if line == "" && len(dataLines) > 0 {
			data := strings.Join(dataLines, "")
			dataLines = dataLines[:0]

			var rpcResp mcpJSONRPCResponse
			if err := json.Unmarshal([]byte(data), &rpcResp); err != nil {
				continue
			}
			// Match by ID or take first response with a result/error
			if expectedID == nil || (rpcResp.ID != nil && *rpcResp.ID == *expectedID) {
				return &rpcResp, nil
			}
		}
	}
	if err := scanner.Err(); err != nil {
		return nil, fmt.Errorf("SSE scanner error: %w", err)
	}
	return nil, fmt.Errorf("no matching response found in SSE stream")
}

func (c *mcpClient) initialize(ctx context.Context) error {
	params := map[string]any{
		"protocolVersion": "2024-11-05",
		"capabilities":    map[string]any{},
		"clientInfo": map[string]any{
			"name":    "picoclaw",
			"version": "1.0.0",
		},
	}

	resp, err := c.sendRequest(ctx, "initialize", params, true)
	if err != nil {
		return fmt.Errorf("initialize handshake: %w", err)
	}
	if resp.Error != nil {
		return fmt.Errorf("initialize error %d: %s", resp.Error.Code, resp.Error.Message)
	}

	// Lock the session ID — don't let subsequent responses overwrite it.
	c.mu.Lock()
	c.sessionLock = true
	c.mu.Unlock()

	// Send the required initialized notification (no response expected).
	_, err = c.sendRequest(ctx, "notifications/initialized", map[string]any{}, false)
	return err
}

func (c *mcpClient) listTools(ctx context.Context) ([]mcpToolSchema, error) {
	resp, err := c.sendRequest(ctx, "tools/list", map[string]any{}, true)
	if err != nil {
		return nil, fmt.Errorf("tools/list: %w", err)
	}
	if resp.Error != nil {
		return nil, fmt.Errorf("tools/list error %d: %s", resp.Error.Code, resp.Error.Message)
	}

	var result mcpToolsListResult
	if err := json.Unmarshal(resp.Result, &result); err != nil {
		return nil, fmt.Errorf("parse tools/list result: %w", err)
	}
	return result.Tools, nil
}

func (c *mcpClient) callTool(ctx context.Context, name string, arguments map[string]any) (*mcpToolCallResult, error) {
	params := map[string]any{
		"name":      name,
		"arguments": arguments,
	}

	resp, err := c.sendRequest(ctx, "tools/call", params, true)
	if err != nil {
		// On session-not-found (404), re-initialize and retry once.
		if strings.Contains(err.Error(), "HTTP 404") {
			logger.WarnCF("mcp", "Session lost, re-initializing",
				map[string]any{"tool": name, "url": c.url})
			c.mu.Lock()
			c.sessionID = ""
			c.sessionLock = false
			c.mu.Unlock()
			if reinitErr := c.initialize(ctx); reinitErr != nil {
				return nil, fmt.Errorf("tools/call %q: session lost and re-init failed: %w", name, reinitErr)
			}
			resp, err = c.sendRequest(ctx, "tools/call", params, true)
			if err != nil {
				return nil, fmt.Errorf("tools/call %q (after re-init): %w", name, err)
			}
		} else {
			return nil, fmt.Errorf("tools/call %q: %w", name, err)
		}
	}
	if resp.Error != nil {
		return nil, fmt.Errorf("tools/call %q error %d: %s", name, resp.Error.Code, resp.Error.Message)
	}

	var result mcpToolCallResult
	if err := json.Unmarshal(resp.Result, &result); err != nil {
		return nil, fmt.Errorf("parse tools/call result for %q: %w", name, err)
	}
	return &result, nil
}

// startSSEKeepalive opens a persistent GET SSE connection to the MCP server.
// This keeps the session alive by providing a stream for server-initiated messages
// (notably heartbeat pings). It responds to any ping requests automatically.
func (c *mcpClient) startSSEKeepalive(ctx context.Context) {
	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			default:
			}
			if err := c.runSSEKeepalive(ctx); err != nil && ctx.Err() == nil {
				logger.WarnCF("mcp", "SSE keepalive stream ended, reconnecting",
					map[string]any{"url": c.url, "error": err.Error()})
			}
			select {
			case <-ctx.Done():
				return
			case <-time.After(2 * time.Second):
			}
		}
	}()
}

// runSSEKeepalive opens one GET SSE stream and reads it until it closes or the
// context is cancelled. It responds to server-initiated ping requests inline.
func (c *mcpClient) runSSEKeepalive(ctx context.Context) error {
	c.mu.Lock()
	sessionID := c.sessionID
	c.mu.Unlock()
	if sessionID == "" {
		return fmt.Errorf("no session ID")
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.url, nil)
	if err != nil {
		return fmt.Errorf("create SSE request: %w", err)
	}
	req.Header.Set("Accept", "text/event-stream")
	req.Header.Set("mcp-session-id", sessionID)

	resp, err := c.sseClient.Do(req)
	if err != nil {
		return fmt.Errorf("SSE GET: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 400 {
		body, _ := io.ReadAll(resp.Body)
		return fmt.Errorf("SSE stream HTTP %d: %s", resp.StatusCode, string(body))
	}

	scanner := bufio.NewScanner(resp.Body)
	scanner.Buffer(make([]byte, 64*1024), 1024*1024)

	var dataLines []string
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, "data: ") {
			dataLines = append(dataLines, strings.TrimPrefix(line, "data: "))
		} else if line == "" && len(dataLines) > 0 {
			data := strings.Join(dataLines, "")
			dataLines = dataLines[:0]

			var msg mcpJSONRPCRequest
			if err := json.Unmarshal([]byte(data), &msg); err != nil {
				continue
			}
			// Respond to server-initiated ping requests to keep the session alive.
			if msg.Method == "ping" && msg.ID != nil {
				id := *msg.ID
				go func() {
					pingCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
					defer cancel()
					if err := c.sendPingResponse(pingCtx, id); err != nil && ctx.Err() == nil {
						logger.WarnCF("mcp", "Failed to send ping response",
							map[string]any{"error": err.Error()})
					}
				}()
			}
		}
	}
	return scanner.Err()
}

// sendPingResponse sends a JSON-RPC ping response back to the MCP server.
func (c *mcpClient) sendPingResponse(ctx context.Context, id int) error {
	payload := map[string]any{
		"jsonrpc": "2.0",
		"id":      id,
		"result":  map[string]any{},
	}
	data, err := json.Marshal(payload)
	if err != nil {
		return err
	}

	httpReq, err := http.NewRequestWithContext(ctx, http.MethodPost, c.url, bytes.NewReader(data))
	if err != nil {
		return err
	}
	httpReq.Header.Set("Content-Type", "application/json")
	httpReq.Header.Set("Accept", "application/json, text/event-stream")

	c.mu.Lock()
	sessionID := c.sessionID
	c.mu.Unlock()
	if sessionID != "" {
		httpReq.Header.Set("mcp-session-id", sessionID)
	}

	httpResp, err := c.client.Do(httpReq)
	if err != nil {
		return err
	}
	io.Copy(io.Discard, httpResp.Body) //nolint:errcheck
	httpResp.Body.Close()
	return nil
}

// LoadMCPTools connects to all configured MCP servers, discovers their tools,
// and returns proxy Tool implementations. Unavailable servers are logged and skipped.
func LoadMCPTools(ctx context.Context, mcpCfg config.MCPConfig) []Tool {
	var allTools []Tool

	for name, srv := range mcpCfg.Servers {
		if srv.URL == "" {
			logger.WarnCF("mcp", "Skipping MCP server with empty URL",
				map[string]any{"server": name})
			continue
		}
		if srv.Type != "" && srv.Type != "url" {
			logger.WarnCF("mcp", "Unsupported MCP transport type, only 'url' is supported",
				map[string]any{"server": name, "type": srv.Type})
			continue
		}

		serverTools, err := loadToolsFromMCPServer(ctx, name, srv.URL)
		if err != nil {
			logger.WarnCF("mcp", "Failed to connect to MCP server (agent will run without it)",
				map[string]any{"server": name, "url": srv.URL, "error": err.Error()})
			continue
		}

		logger.InfoCF("mcp", "MCP server connected",
			map[string]any{"server": name, "url": srv.URL, "tools": len(serverTools)})
		allTools = append(allTools, serverTools...)
	}

	return allTools
}

func loadToolsFromMCPServer(ctx context.Context, serverName, url string) ([]Tool, error) {
	client := newMCPClient(url)

	initCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()

	if err := client.initialize(initCtx); err != nil {
		return nil, fmt.Errorf("initialize %q: %w", serverName, err)
	}

	// Start a persistent SSE keepalive so the server's heartbeat pings succeed.
	// Without this, the Playwright MCP server closes the session ~5 seconds after
	// initialization (heartbeat timeout), causing 404 on the next tool call.
	client.startSSEKeepalive(ctx)

	schemas, err := client.listTools(initCtx)
	if err != nil {
		return nil, fmt.Errorf("list tools from %q: %w", serverName, err)
	}

	proxyTools := make([]Tool, 0, len(schemas))
	for _, schema := range schemas {
		var params map[string]any
		if len(schema.InputSchema) > 0 {
			if err := json.Unmarshal(schema.InputSchema, &params); err != nil {
				params = map[string]any{"type": "object", "properties": map[string]any{}}
			}
		} else {
			params = map[string]any{"type": "object", "properties": map[string]any{}}
		}

		proxyTools = append(proxyTools, &MCPProxyTool{
			name:        schema.Name,
			description: schema.Description,
			parameters:  params,
			client:      client,
		})
	}
	return proxyTools, nil
}
