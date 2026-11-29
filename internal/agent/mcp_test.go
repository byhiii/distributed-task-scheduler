package agent

import (
	"bytes"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/gin-gonic/gin"
)

func mcpServer(t *testing.T, tools *ToolRegistry) *gin.Engine {
	t.Helper()
	gin.SetMode(gin.TestMode)
	h := NewMCPHandler(tools, newFakeStore())
	r := gin.New()
	r.POST("/mcp", h.Handle)
	return r
}

func rpcCall(t *testing.T, r *gin.Engine, body map[string]any) (int, map[string]any) {
	t.Helper()
	b, _ := json.Marshal(body)
	req := httptest.NewRequest(http.MethodPost, "/mcp", bytes.NewReader(b))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	r.ServeHTTP(w, req)
	var out map[string]any
	if err := json.Unmarshal(w.Body.Bytes(), &out); err != nil {
		t.Fatalf("响应不是 JSON: %s", w.Body.String())
	}
	return w.Code, out
}

func TestMCP_Initialize(t *testing.T) {
	r := mcpServer(t, NewToolRegistry(reportTool{calls: &[]string{}}))
	code, out := rpcCall(t, r, map[string]any{
		"jsonrpc": "2.0", "id": 1, "method": "initialize",
	})
	if code != http.StatusOK {
		t.Fatalf("HTTP %d", code)
	}
	result := out["result"].(map[string]any)
	if result["protocolVersion"] != mcpProtocolVersion {
		t.Fatalf("协议版本: %v", result["protocolVersion"])
	}
	caps := result["capabilities"].(map[string]any)
	if _, ok := caps["tools"]; !ok {
		t.Fatal("缺少 tools capability")
	}
}

func TestMCP_ToolsList(t *testing.T) {
	tools := NewToolRegistry(
		demoTool{name: "query_failed_instances", calls: &[]string{}},
		reportTool{calls: &[]string{}},
	)
	r := mcpServer(t, tools)
	_, out := rpcCall(t, r, map[string]any{
		"jsonrpc": "2.0", "id": 2, "method": "tools/list",
	})
	result := out["result"].(map[string]any)
	items := result["tools"].([]any)
	if len(items) != 2 {
		t.Fatalf("工具数: got %d want 2", len(items))
	}
	first := items[0].(map[string]any)
	if first["inputSchema"] == nil {
		t.Fatal("MCP 工具缺少 inputSchema")
	}
}

func TestMCP_ToolsCall(t *testing.T) {
	var calls []string
	tools := NewToolRegistry(demoTool{name: "query_failed_instances", calls: &calls})
	r := mcpServer(t, tools)
	code, out := rpcCall(t, r, map[string]any{
		"jsonrpc": "2.0", "id": 3, "method": "tools/call",
		"params": map[string]any{
			"name":      "query_failed_instances",
			"arguments": map[string]any{"hours": 1.0},
		},
	})
	if code != http.StatusOK || out["error"] != nil {
		t.Fatalf("调用失败: code=%d out=%v", code, out)
	}
	result := out["result"].(map[string]any)
	if result["isError"] != false {
		t.Fatalf("isError: %v", result["isError"])
	}
	content := result["content"].([]any)
	if len(content) == 0 {
		t.Fatal("content 为空")
	}
	if len(calls) != 1 {
		t.Fatalf("工具实际调用次数: %d", len(calls))
	}
}

func TestMCP_UnknownTool(t *testing.T) {
	r := mcpServer(t, NewToolRegistry())
	_, out := rpcCall(t, r, map[string]any{
		"jsonrpc": "2.0", "id": 4, "method": "tools/call",
		"params": map[string]any{"name": "no_such_tool", "arguments": map[string]any{}},
	})
	errObj := out["error"].(map[string]any)
	if errObj["code"] == nil {
		t.Fatal("未知工具应返回 JSON-RPC error")
	}
}
