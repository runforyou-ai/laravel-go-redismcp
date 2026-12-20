package redismcp_test

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/modelcontextprotocol/go-sdk/mcp"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/laraveltest"

	redismcp "github.com/runforyou-ai/laravel-go-redismcp"
)

func newRedisTestClient(t *testing.T, extraEnv map[string]string, configure func(*config.Config, *config.Env), pkgOpts ...func(*redismcp.Config)) (*laraveltest.Client, *miniredis.Miniredis) {
	t.Helper()

	mr := miniredis.RunT(t)
	env := map[string]string{
		"REDIS_URL": "redis://" + mr.Addr(),
	}
	for k, v := range extraEnv {
		env[k] = v
	}

	opts := laravel.Options{
		Configure: configure,
		Packages: []laravel.Package{
			redismcp.New(pkgOpts...),
		},
	}

	client := laraveltest.New(t, opts, laraveltest.Env(env))
	return client, mr
}

func callMCP(t *testing.T, client *laraveltest.Client, token string, body map[string]any) map[string]any {
	t.Helper()

	payload, err := json.Marshal(body)
	if err != nil {
		t.Fatalf("marshal MCP request: %v", err)
	}
	req := client.WithHeader("Accept", "application/json, text/event-stream")
	if token != "" {
		req = req.WithHeader("Authorization", "Bearer "+token)
	}
	resp := req.PostBody("/ops/redis/mcp", "application/json", payload)
	resp.AssertStatus(http.StatusOK)

	var out map[string]any
	if err := json.Unmarshal([]byte(resp.Body), &out); err != nil {
		t.Fatalf("unmarshal MCP response: %v (body=%s)", err, resp.Body)
	}
	return out
}

func extractStructuredContent(t *testing.T, resp map[string]any) map[string]any {
	t.Helper()

	result, ok := resp["result"].(map[string]any)
	if !ok {
		t.Fatalf("expected result map, got %#v", resp)
	}
	if isErr, _ := result["isError"].(bool); isErr {
		t.Fatalf("unexpected MCP tool error: %#v", result)
	}
	structured, ok := result["structuredContent"].(map[string]any)
	if !ok {
		t.Fatalf("expected structuredContent map, got %#v", result)
	}
	return structured
}

func assertToolError(t *testing.T, resp map[string]any, substr string) {
	t.Helper()

	result, ok := resp["result"].(map[string]any)
	if !ok {
		t.Fatalf("expected result map, got %#v", resp)
	}
	if isErr, _ := result["isError"].(bool); !isErr {
		t.Fatalf("expected tool error containing %q, got success %#v", substr, result)
	}
	raw, _ := json.Marshal(result)
	if !strings.Contains(string(raw), substr) {
		t.Fatalf("expected error containing %q, got %s", substr, string(raw))
	}
}

func TestAuthAndDisabledState(t *testing.T) {
	t.Parallel()

	disabled, _ := newRedisTestClient(t, nil, nil)
	disabled.PostJSON("/ops/redis/mcp", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).
		AssertStatus(http.StatusNotFound)

	client, _ := newRedisTestClient(t, map[string]string{
		"OPS_REDIS_TOKEN": "secret-redis-token",
	}, nil)
	client.PostJSON("/ops/redis/mcp", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).
		AssertStatus(http.StatusUnauthorized).
		AssertHeader("WWW-Authenticate", "Bearer")
	client.WithHeader("Authorization", "Bearer wrong-token").
		PostJSON("/ops/redis/mcp", map[string]any{"jsonrpc": "2.0", "id": 1, "method": "tools/list"}).
		AssertStatus(http.StatusUnauthorized)

	res := callMCP(t, client, "secret-redis-token", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/list",
	})
	resultMap, ok := res["result"].(map[string]any)
	if !ok {
		t.Fatalf("expected result map, got %#v", res)
	}
	tools, _ := resultMap["tools"].([]any)
	if len(tools) != 5 {
		t.Fatalf("expected 5 built-in tools, got %d (%#v)", len(tools), tools)
	}
}

func TestRedisInfoAndScan(t *testing.T) {
	t.Parallel()

	client, mr := newRedisTestClient(t, map[string]string{"OPS_REDIS_TOKEN": "tok"}, nil)
	_ = mr.Set("app:string:1", "hello")
	mr.SetTTL("app:string:1", 2*time.Minute)
	mr.HSet("app:hash:1", "k1", "v1")
	_, _ = mr.ZAdd("app:zset:1", 100, "m1")

	infoRes := callMCP(t, client, "tok", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "ops_redis_info",
			"arguments": map[string]any{"section": "clients"},
		},
	})
	info := extractStructuredContent(t, infoRes)
	if int(info["dbsize"].(float64)) != 3 {
		t.Fatalf("expected dbsize=3, got %#v", info["dbsize"])
	}
	summary := info["summary"].(map[string]any)
	if summary["connected_clients"] == "" {
		t.Fatalf("expected connected_clients in summary, got %#v", summary)
	}

	badSection := callMCP(t, client, "tok", map[string]any{
		"jsonrpc": "2.0",
		"id":      101,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "ops_redis_info",
			"arguments": map[string]any{"section": "server flushall"},
		},
	})
	assertToolError(t, badSection, "非法 INFO section")

	scanRes := callMCP(t, client, "tok", map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "ops_redis_scan",
			"arguments": map[string]any{
				"pattern":   "app:*",
				"with_meta": true,
			},
		},
	})
	scanned := extractStructuredContent(t, scanRes)
	if int(scanned["count"].(float64)) != 3 {
		t.Fatalf("expected 3 scanned keys, got %#v", scanned)
	}
	keys := scanned["keys"].([]any)
	foundString := false
	for _, raw := range keys {
		item := raw.(map[string]any)
		if item["key"] == "app:string:1" {
			foundString = true
			if item["type"] != "string" {
				t.Fatalf("expected type=string, got %#v", item)
			}
			if item["ttl_seconds"].(float64) <= 0 {
				t.Fatalf("expected positive ttl_seconds, got %#v", item)
			}
		}
	}
	if !foundString {
		t.Fatalf("expected app:string:1 in scanned keys, got %#v", keys)
	}
}

func TestRedisGetAcrossTypesAndTruncation(t *testing.T) {
	t.Parallel()

	client, mr := newRedisTestClient(t, map[string]string{"OPS_REDIS_TOKEN": "tok"}, nil, func(cfg *redismcp.Config) {
		cfg.MaxValueLen = 40
	})

	_ = mr.Set("k:json", `{"merchant_id":9001,"ok":true}`)
	_ = mr.Set("k:long", strings.Repeat("x", 80))
	mr.HSet("k:hash", "a", "1", "b", "2", "c", "3")
	_, _ = mr.Push("k:list", "first", "second", "third")
	_, _ = mr.SetAdd("k:set", "s1", "s2")
	_, _ = mr.ZAdd("k:zset", 10, "old")
	_, _ = mr.ZAdd("k:zset", 20, "new")

	missing := extractStructuredContent(t, callMCP(t, client, "tok", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params":  map[string]any{"name": "ops_redis_get", "arguments": map[string]any{"key": "k:missing"}},
	}))
	if missing["exists"].(bool) {
		t.Fatalf("expected exists=false, got %#v", missing)
	}

	jsonGot := extractStructuredContent(t, callMCP(t, client, "tok", map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params":  map[string]any{"name": "ops_redis_get", "arguments": map[string]any{"key": "k:json"}},
	}))
	jsonVal, ok := jsonGot["value"].(map[string]any)
	if !ok || int(jsonVal["merchant_id"].(float64)) != 9001 {
		t.Fatalf("expected parsed json value, got %#v", jsonGot)
	}

	longGot := extractStructuredContent(t, callMCP(t, client, "tok", map[string]any{
		"jsonrpc": "2.0",
		"id":      3,
		"method":  "tools/call",
		"params":  map[string]any{"name": "ops_redis_get", "arguments": map[string]any{"key": "k:long"}},
	}))
	if !longGot["truncated"].(bool) || !strings.HasSuffix(longGot["value"].(string), "…(truncated)") {
		t.Fatalf("expected truncated string, got %#v", longGot)
	}

	hashGot := extractStructuredContent(t, callMCP(t, client, "tok", map[string]any{
		"jsonrpc": "2.0",
		"id":      4,
		"method":  "tools/call",
		"params":  map[string]any{"name": "ops_redis_get", "arguments": map[string]any{"key": "k:hash", "limit": 2}},
	}))
	if int(hashGot["length"].(float64)) != 3 || !hashGot["truncated"].(bool) {
		t.Fatalf("expected truncated hash of length 3, got %#v", hashGot)
	}

	listGot := extractStructuredContent(t, callMCP(t, client, "tok", map[string]any{
		"jsonrpc": "2.0",
		"id":      5,
		"method":  "tools/call",
		"params":  map[string]any{"name": "ops_redis_get", "arguments": map[string]any{"key": "k:list", "limit": 2}},
	}))
	if int(listGot["length"].(float64)) != 3 || !listGot["truncated"].(bool) {
		t.Fatalf("expected truncated list of length 3, got %#v", listGot)
	}

	setGot := extractStructuredContent(t, callMCP(t, client, "tok", map[string]any{
		"jsonrpc": "2.0",
		"id":      6,
		"method":  "tools/call",
		"params":  map[string]any{"name": "ops_redis_get", "arguments": map[string]any{"key": "k:set"}},
	}))
	if int(setGot["length"].(float64)) != 2 {
		t.Fatalf("expected set length 2, got %#v", setGot)
	}

	zsetGot := extractStructuredContent(t, callMCP(t, client, "tok", map[string]any{
		"jsonrpc": "2.0",
		"id":      7,
		"method":  "tools/call",
		"params":  map[string]any{"name": "ops_redis_get", "arguments": map[string]any{"key": "k:zset"}},
	}))
	entries := zsetGot["value"].([]any)
	first := entries[0].(map[string]any)
	if first["member"] != "new" || first["score"].(float64) != 20 {
		t.Fatalf("expected reverse zset order starting with new:20, got %#v", entries)
	}
}

func TestRedisQueueInspectionForGoAndPHP(t *testing.T) {
	t.Parallel()

	client, mr := newRedisTestClient(t, map[string]string{"OPS_REDIS_TOKEN": "tok"}, nil)
	now := time.Now()
	pastMs := float64(now.Add(-5 * time.Second).UnixMilli())
	futureMs := float64(now.Add(5 * time.Minute).UnixMilli())

	// Laravel Go / Rosetta 6-key 队列
	goBase := "queues:{expay-notify-collection}"
	_, _ = mr.RPush(goBase, "job-1", "job-2")
	mr.HSet(goBase+":payloads", "job-1", fmt.Sprintf(`{"version":1,"id":"job-1","job":"expay.notify_collection","dispatched_at":%d,"data":{"order_id":1001}}`, now.Add(-10*time.Second).Unix()))
	mr.HSet(goBase+":payloads", "job-2", fmt.Sprintf(`{"version":1,"id":"job-2","job":"expay.notify_collection","dispatched_at":%d,"data":{"order_id":1002}}`, now.Unix()))
	mr.HSet(goBase+":attempts", "job-1", "1")
	_, _ = mr.ZAdd(goBase+":delayed", pastMs, "job-due")
	_, _ = mr.ZAdd(goBase+":delayed", futureMs, "job-future")
	_, _ = mr.ZAdd(goBase+":reserved", futureMs, "job-running")

	// Laravel PHP 原生 3-key 队列
	phpBase := "expay_database_queues:{notify-payment-order-queue}"
	_, _ = mr.RPush(phpBase, `{"uuid":"u-1","displayName":"App\\Jobs\\NotifyPaymentOrder","attempts":1}`)
	_, _ = mr.ZAdd(phpBase+":delayed", float64(now.Add(time.Minute).Unix()), `{"uuid":"u-2"}`)
	_, _ = mr.ZAdd(phpBase+":reserved", float64(now.Add(time.Minute).Unix()), `{"uuid":"u-3"}`)

	goRes := extractStructuredContent(t, callMCP(t, client, "tok", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "ops_redis_queue",
			"arguments": map[string]any{
				"queues":       []string{"expay-notify-collection"},
				"sample_count": 2,
			},
		},
	}))
	goQueue := goRes["queues"].([]any)[0].(map[string]any)
	if goQueue["driver"] != "laravel-go" {
		t.Fatalf("expected driver=laravel-go, got %#v", goQueue)
	}
	if int(goQueue["ready"].(float64)) != 2 || int(goQueue["delayed_due"].(float64)) != 1 || int(goQueue["pending"].(float64)) != 3 || int(goQueue["delayed"].(float64)) != 1 || int(goQueue["reserved"].(float64)) != 1 {
		t.Fatalf("unexpected go queue counts: %#v", goQueue)
	}
	if goQueue["oldest_pending_at"] == "" {
		t.Fatalf("expected oldest_pending_at to be populated, got %#v", goQueue)
	}
	samples := goQueue["samples"].([]any)
	if len(samples) != 2 || samples[0].(map[string]any)["job"] != "expay.notify_collection" {
		t.Fatalf("unexpected go queue samples: %#v", samples)
	}

	phpRes := extractStructuredContent(t, callMCP(t, client, "tok", map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "ops_redis_queue",
			"arguments": map[string]any{
				"queues":       []string{"{notify-payment-order-queue}"},
				"prefix":       "expay_database_",
				"sample_count": 1,
			},
		},
	}))
	phpQueue := phpRes["queues"].([]any)[0].(map[string]any)
	if phpQueue["driver"] != "laravel-php" {
		t.Fatalf("expected driver=laravel-php, got %#v", phpQueue)
	}
	if int(phpQueue["pending"].(float64)) != 1 || int(phpQueue["delayed"].(float64)) != 1 || int(phpQueue["reserved"].(float64)) != 1 {
		t.Fatalf("unexpected php queue counts: %#v", phpQueue)
	}
	phpSamples := phpQueue["samples"].([]any)
	if len(phpSamples) != 1 || phpSamples[0].(map[string]any)["job"] != `App\Jobs\NotifyPaymentOrder` {
		t.Fatalf("unexpected php queue samples: %#v", phpSamples)
	}
}

func TestRedisExecWhitelistAndWriteProtection(t *testing.T) {
	t.Parallel()

	client, mr := newRedisTestClient(t, map[string]string{"OPS_REDIS_TOKEN": "tok"}, nil)
	_, _ = mr.ZAdd("stat:orders", 100, "C1")
	_, _ = mr.ZAdd("stat:orders", 200, "C2")
	_, _ = mr.ZAdd("stat:orders", 300, "C3")

	zcountRes := extractStructuredContent(t, callMCP(t, client, "tok", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name": "ops_redis_exec",
			"arguments": map[string]any{
				"command": "zcount",
				"args":    []string{"stat:orders", "150", "350"},
			},
		},
	}))
	if int(zcountRes["value"].(float64)) != 2 {
		t.Fatalf("expected ZCOUNT=2, got %#v", zcountRes)
	}

	for i, tc := range []struct {
		cmd  string
		args []string
	}{
		{"SET", []string{"hack", "1"}},
		{"DEL", []string{"stat:orders"}},
		{"FLUSHALL", nil},
		{"EVAL", []string{"return 1", "0"}},
		{"BLPOP", []string{"q", "1"}},
		{"CONFIG", []string{"GET", "*"}},
		{"CLUSTER", []string{"RESET"}},
		{"OBJECT", []string{"HELP"}},
	} {
		resp := callMCP(t, client, "tok", map[string]any{
			"jsonrpc": "2.0",
			"id":      10 + i,
			"method":  "tools/call",
			"params": map[string]any{
				"name": "ops_redis_exec",
				"arguments": map[string]any{
					"command": tc.cmd,
					"args":    tc.args,
				},
			},
		})
		assertToolError(t, resp, "不支持")
	}

	if mr.Exists("hack") {
		t.Fatal("blocked SET command unexpectedly modified Redis")
	}
}

func TestConfigureReadOnlyAndCustomTools(t *testing.T) {
	t.Parallel()

	roMR := miniredis.RunT(t)
	_ = roMR.Set("only_on_ro", "yes")

	type pingArgs struct{}
	type pingRes struct {
		OK bool `json:"ok"`
	}

	client, _ := newRedisTestClient(
		t,
		map[string]string{
			"OPS_REDIS_TOKEN": "tok",
			"OPS_REDIS_URL":   "redis://" + roMR.Addr(),
		},
		redismcp.ConfigureReadOnly,
		func(cfg *redismcp.Config) {
			cfg.RegisterTools = func(s *mcp.Server) {
				mcp.AddTool(s, &mcp.Tool{
					Name:        "ops_custom_ping",
					Description: "custom tool",
				}, func(_ context.Context, _ *mcp.CallToolRequest, _ pingArgs) (*mcp.CallToolResult, pingRes, error) {
					return nil, pingRes{OK: true}, nil
				})
			}
		},
	)

	got := extractStructuredContent(t, callMCP(t, client, "tok", map[string]any{
		"jsonrpc": "2.0",
		"id":      1,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "ops_redis_get",
			"arguments": map[string]any{"key": "only_on_ro"},
		},
	}))
	if got["connection"] != redismcp.DefaultConnectionName || got["value"] != "yes" {
		t.Fatalf("expected read from redismcp connection, got %#v", got)
	}

	custom := extractStructuredContent(t, callMCP(t, client, "tok", map[string]any{
		"jsonrpc": "2.0",
		"id":      2,
		"method":  "tools/call",
		"params": map[string]any{
			"name":      "ops_custom_ping",
			"arguments": map[string]any{},
		},
	}))
	if !custom["ok"].(bool) {
		t.Fatalf("expected custom tool ok=true, got %#v", custom)
	}
}
