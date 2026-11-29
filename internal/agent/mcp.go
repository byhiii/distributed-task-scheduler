package agent

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sort"

	"github.com/gin-gonic/gin"
)

// MCP 兼容层：暴露 JSON-RPC 2.0 的 tools/list 与 tools/call。
//
// 这是 MCP 协议里最核心的能力发现与调用部分（对应 MCP 的
// "Tools" capability）。完整 MCP 还包含 resources / prompts / stdio 传输，
// 本项目只实现工具调用面——因为诊断 Agent 的扩展点就是工具。
//
// 设计原则：复用现有 ToolRegistry，不另起一套工具定义，避免两份 schema 漂移。

const (
	mcpProtocolVersion = "2025-06-18"
	mcpJSONRPCVersion  = "2.0"
)

type mcpRequest struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

type mcpResponse struct {
	JSONRPC string          `json:"jsonrpc"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   *mcpError       `json:"error,omitempty"`
}

type mcpError struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
}

// MCPHandler 把工具注册表暴露为 MCP 端点。
type MCPHandler struct {
	tools *ToolRegistry
	store RuntimeStore
}

func NewMCPHandler(tools *ToolRegistry, store RuntimeStore) *MCPHandler {
	return &MCPHandler{tools: tools, store: store}
}

// Handle 处理 POST /mcp 的 JSON-RPC 请求。
func (h *MCPHandler) Handle(c *gin.Context) {
	var req mcpRequest
	if err := c.ShouldBindJSON(&req); err != nil {
		c.JSON(http.StatusBadRequest, mcpResponse{
			JSONRPC: mcpJSONRPCVersion, ID: json.RawMessage("null"),
			Error: &mcpError{Code: -32700, Message: "JSON 解析失败: " + err.Error()},
		})
		return
	}
	if req.JSONRPC != mcpJSONRPCVersion {
		c.JSON(http.StatusOK, mcpResponse{
			JSONRPC: mcpJSONRPCVersion, ID: req.ID,
			Error: &mcpError{Code: -32600, Message: "jsonrpc 必须是 2.0"},
		})
		return
	}

	var result any
	var rpcErr *mcpError
	switch req.Method {
	case "initialize":
		result = map[string]any{
			"protocolVersion": mcpProtocolVersion,
			"capabilities":    map[string]any{"tools": map[string]any{"listChanged": false}},
			"serverInfo":      map[string]any{"name": "dts-agent-mcp", "version": "1.0.0"},
		}
	case "tools/list":
		result = h.listTools()
	case "tools/call":
		result, rpcErr = h.callTool(c.Request.Context(), req.Params)
	default:
		rpcErr = &mcpError{Code: -32601, Message: "未知方法: " + req.Method}
	}

	resp := mcpResponse{JSONRPC: mcpJSONRPCVersion, ID: req.ID, Result: result, Error: rpcErr}
	c.JSON(http.StatusOK, resp)
}

func (h *MCPHandler) listTools() map[string]any {
	schemas := h.tools.Schemas()
	sort.Slice(schemas, func(i, j int) bool { return schemas[i].Name < schemas[j].Name })
	// MCP 的 tools/list 要求 inputSchema（JSON Schema），我们直接复用 Function Calling 的 parameters。
	items := make([]map[string]any, 0, len(schemas))
	for _, s := range schemas {
		items = append(items, map[string]any{
			"name": s.Name, "description": s.Description,
			"inputSchema": json.RawMessage(s.Parameters),
		})
	}
	return map[string]any{"tools": items}
}

type mcpCallParams struct {
	Name      string         `json:"name"`
	Arguments map[string]any `json:"arguments"`
}

func (h *MCPHandler) callTool(ctx context.Context, raw json.RawMessage) (any, *mcpError) {
	var params mcpCallParams
	if err := json.Unmarshal(raw, &params); err != nil {
		return nil, &mcpError{Code: -32602, Message: "params 解析失败: " + err.Error()}
	}
	tool, ok := h.tools.Get(params.Name)
	if !ok {
		return nil, &mcpError{Code: -32602, Message: fmt.Sprintf("工具 %q 不存在", params.Name)}
	}
	if err := tool.Validate(params.Arguments); err != nil {
		return nil, &mcpError{Code: -32602, Message: "参数校验失败: " + err.Error()}
	}

	// MCP 工具调用不绑定 Agent run，走直接执行；副作用工具用 argsHash 的
	// "mcp" 伪 runID 做幂等，避免同一请求重试重复产生副作用。
	var runID uint64
	if tool.HasSideEffect() && h.store != nil {
		runID = mcpIdempotencyRunID
	}
	argsBytes, _ := json.Marshal(params.Arguments)
	call := ToolCall{
		ID:   "mcp-" + HashArgs(params.Name, argsBytes)[:12],
		Name: params.Name, Arguments: argsBytes,
	}
	text, err := h.tools.ValidateAndExecute(ctx, call, h.store, runID)
	if err != nil {
		// MCP 约定：工具执行错误放在 result 里（isError=true），不是 JSON-RPC error。
		return map[string]any{
			"content": []map[string]any{{"type": "text", "text": err.Error()}},
			"isError": true,
		}, nil
	}
	return map[string]any{
		"content": []map[string]any{{"type": "text", "text": text}},
		"isError": false,
	}, nil
}

// mcpIdempotencyRunID 是 MCP 无状态调用时的幂等命名空间。
const mcpIdempotencyRunID uint64 = 0
