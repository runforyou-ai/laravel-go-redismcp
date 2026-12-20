package redismcp

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	"go.laravel.com/redis"
)

// allowedReadOnlyCommands 定义 ops_redis_exec 放行的只读命令白名单。
var allowedReadOnlyCommands = map[string]bool{
	"PING":             true,
	"DBSIZE":           true,
	"EXISTS":           true,
	"TYPE":             true,
	"TTL":              true,
	"PTTL":             true,
	"GET":              true,
	"MGET":             true,
	"STRLEN":           true,
	"GETRANGE":         true,
	"HLEN":             true,
	"HGET":             true,
	"HMGET":            true,
	"HKEYS":            true,
	"HEXISTS":          true,
	"HGETALL":          true,
	"LLEN":             true,
	"LRANGE":           true,
	"LINDEX":           true,
	"LPOS":             true,
	"SCARD":            true,
	"SISMEMBER":        true,
	"SMISMEMBER":       true,
	"SMEMBERS":         true,
	"ZCARD":            true,
	"ZCOUNT":           true,
	"ZSCORE":           true,
	"ZMSCORE":          true,
	"ZRANK":            true,
	"ZREVRANK":         true,
	"ZRANGE":           true,
	"ZREVRANGE":        true,
	"ZRANGEBYSCORE":    true,
	"ZREVRANGEBYSCORE": true,
	"ZLEXCOUNT":        true,
	"ZRANGEBYLEX":      true,
	"ZREVRANGEBYLEX":   true,
	"XLEN":             true,
	"XRANGE":           true,
	"XREVRANGE":        true,
	"PFCOUNT":          true,
	"GETBIT":           true,
	"BITCOUNT":         true,
	"BITPOS":           true,
	"OBJECT":           true,
	"CLUSTER":          true,
}

var allowedSubcommands = map[string]map[string]bool{
	"OBJECT": {
		"ENCODING": true,
		"IDLETIME": true,
		"FREQ":     true,
		"REFCOUNT": true,
	},
	"CLUSTER": {
		"INFO":    true,
		"SLOTS":   true,
		"NODES":   true,
		"KEYSLOT": true,
	},
}

func (h *mcpHandler) resolveClient(ctx context.Context) (redis.Client, error) {
	client, err := redis.Manager(ctx).Client(h.cfg.Connection)
	if err != nil {
		return nil, fmt.Errorf("获取 Redis 连接 %q 失败：%w", h.cfg.Connection, err)
	}
	return client, nil
}

func (h *mcpHandler) clampCollectionLimit(limit int) int {
	if limit <= 0 {
		return h.cfg.DefaultCollection
	}
	if limit > h.cfg.MaxCollectionLimit {
		return h.cfg.MaxCollectionLimit
	}
	return limit
}

// --- ops_redis_info ---

type redisInfoArgs struct {
	Section string `json:"section,omitempty" jsonschema:"可选：INFO 分区名（如 server、memory、clients、stats、keyspace、replication、cluster）；留空返回核心摘要与全部分区键值"`
}

type redisInfoResult struct {
	Connection string                       `json:"connection"`
	PingMS     int64                        `json:"ping_ms"`
	DBSize     int64                        `json:"dbsize"`
	Summary    map[string]string            `json:"summary"`
	Sections   map[string]map[string]string `json:"sections"`
	DurationMS int64                        `json:"duration_ms"`
}

func (h *mcpHandler) handleRedisInfo(ctx context.Context, _ *mcp.CallToolRequest, in redisInfoArgs) (*mcp.CallToolResult, redisInfoResult, error) {
	start := time.Now()
	status := "ok"
	section := strings.TrimSpace(in.Section)
	defer func() {
		slog.InfoContext(ctx, "redismcp tool called",
			"tool", h.cfg.ToolPrefix+"redis_info",
			"connection", h.cfg.Connection,
			"section", section,
			"status", status,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	}()

	if section != "" && !isSafeToken(section) {
		status = "rejected"
		return nil, redisInfoResult{}, fmt.Errorf("非法 INFO section：%q", section)
	}

	client, err := h.resolveClient(ctx)
	if err != nil {
		status = "error"
		return nil, redisInfoResult{}, err
	}

	qctx, cancel := context.WithTimeout(ctx, h.cfg.CommandTimeout)
	defer cancel()

	pingStart := time.Now()
	if err := client.Ping(qctx).Err(); err != nil {
		status = "error"
		return nil, redisInfoResult{}, fmt.Errorf("Redis PING 失败：%w", err)
	}
	pingMS := time.Since(pingStart).Milliseconds()

	dbSize, err := client.DBSize(qctx).Result()
	if err != nil {
		status = "error"
		return nil, redisInfoResult{}, fmt.Errorf("查询 DBSIZE 失败：%w", err)
	}

	var rawInfo string
	if section != "" {
		rawInfo, err = client.Info(qctx, section).Result()
	} else {
		rawInfo, err = client.Info(qctx).Result()
	}
	if err != nil {
		status = "error"
		return nil, redisInfoResult{}, fmt.Errorf("查询 INFO 失败：%w", err)
	}

	sections, summary := parseRedisInfo(rawInfo)
	return nil, redisInfoResult{
		Connection: h.cfg.Connection,
		PingMS:     pingMS,
		DBSize:     dbSize,
		Summary:    summary,
		Sections:   sections,
		DurationMS: time.Since(start).Milliseconds(),
	}, nil
}

func parseRedisInfo(raw string) (map[string]map[string]string, map[string]string) {
	sections := map[string]map[string]string{}
	summary := map[string]string{}
	summaryKeys := map[string]bool{
		"redis_version":             true,
		"valkey_version":            true,
		"redis_mode":                true,
		"uptime_in_seconds":         true,
		"connected_clients":         true,
		"used_memory_human":         true,
		"used_memory_peak_human":    true,
		"maxmemory_human":           true,
		"instantaneous_ops_per_sec": true,
		"total_commands_processed":  true,
		"role":                      true,
		"cluster_enabled":           true,
		"keyspace_hits":             true,
		"keyspace_misses":           true,
	}

	current := "default"
	for line := range strings.Lines(raw) {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		if strings.HasPrefix(line, "#") {
			name := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(line, "#")))
			if name != "" {
				current = name
			}
			continue
		}
		k, v, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		k = strings.TrimSpace(k)
		v = strings.TrimSpace(v)
		if sections[current] == nil {
			sections[current] = map[string]string{}
		}
		sections[current][k] = v
		if summaryKeys[k] {
			summary[k] = v
		}
	}

	return sections, summary
}

// --- ops_redis_scan ---

type redisScanArgs struct {
	Pattern  string `json:"pattern,omitempty" jsonschema:"可选：键匹配模式，默认 *"`
	Cursor   uint64 `json:"cursor,omitempty" jsonschema:"可选：上次 SCAN 返回的游标，默认 0"`
	Limit    int    `json:"limit,omitempty" jsonschema:"可选：最多返回键数量，默认 50，上限 200"`
	Type     string `json:"type,omitempty" jsonschema:"可选：按类型过滤（string、hash、list、set、zset、stream）"`
	WithMeta bool   `json:"with_meta,omitempty" jsonschema:"可选：是否附带每个键的 type 与 ttl_seconds 元信息"`
}

type redisScanItem struct {
	Key        string  `json:"key"`
	Type       string  `json:"type,omitempty"`
	TTLSeconds float64 `json:"ttl_seconds,omitempty"`
	Persistent bool    `json:"persistent,omitempty"`
}

type redisScanResult struct {
	Connection    string          `json:"connection"`
	Pattern       string          `json:"pattern"`
	Keys          []redisScanItem `json:"keys"`
	Count         int             `json:"count"`
	NextCursor    uint64          `json:"next_cursor"`
	Finished      bool            `json:"finished"`
	ScannedRounds int             `json:"scanned_rounds"`
	Truncated     bool            `json:"truncated"`
	DurationMS    int64           `json:"duration_ms"`
}

func (h *mcpHandler) handleRedisScan(ctx context.Context, _ *mcp.CallToolRequest, in redisScanArgs) (*mcp.CallToolResult, redisScanResult, error) {
	start := time.Now()
	status := "ok"
	pattern := strings.TrimSpace(in.Pattern)
	if pattern == "" {
		pattern = "*"
	}
	keyType := strings.ToLower(strings.TrimSpace(in.Type))
	var count int
	defer func() {
		slog.InfoContext(ctx, "redismcp tool called",
			"tool", h.cfg.ToolPrefix+"redis_scan",
			"connection", h.cfg.Connection,
			"pattern", pattern,
			"type", keyType,
			"count", count,
			"status", status,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	}()

	if keyType != "" && !isAllowedScanType(keyType) {
		status = "rejected"
		return nil, redisScanResult{}, fmt.Errorf("不支持的 type 过滤值：%q", keyType)
	}

	limit := in.Limit
	if limit <= 0 {
		limit = h.cfg.DefaultScanLimit
	}
	if limit > h.cfg.MaxScanLimit {
		limit = h.cfg.MaxScanLimit
	}

	client, err := h.resolveClient(ctx)
	if err != nil {
		status = "error"
		return nil, redisScanResult{}, err
	}

	qctx, cancel := context.WithTimeout(ctx, h.cfg.CommandTimeout)
	defer cancel()

	cursor := in.Cursor
	seen := make(map[string]struct{}, limit)
	collected := make([]string, 0, min(limit, 64))
	rounds := 0
	truncated := false
	batchCount := int64(max(limit*2, 100))

	for rounds < h.cfg.MaxScanRounds && len(collected) < limit {
		var batch []string
		var next uint64
		if keyType != "" {
			batch, next, err = client.ScanType(qctx, cursor, pattern, batchCount, keyType).Result()
		} else {
			batch, next, err = client.Scan(qctx, cursor, pattern, batchCount).Result()
		}
		if err != nil {
			status = "error"
			return nil, redisScanResult{}, fmt.Errorf("SCAN 失败：%w", err)
		}
		rounds++
		cursor = next

		for _, k := range batch {
			if _, exists := seen[k]; exists {
				continue
			}
			if len(collected) >= limit {
				truncated = true
				break
			}
			seen[k] = struct{}{}
			collected = append(collected, k)
		}
		if cursor == 0 {
			break
		}
	}
	if cursor != 0 && len(collected) >= limit {
		truncated = true
	}

	items := make([]redisScanItem, len(collected))
	for i, k := range collected {
		items[i] = redisScanItem{Key: k}
	}

	if in.WithMeta && len(items) > 0 {
		typeCmds := make([]*redis.StatusCmd, len(items))
		ttlCmds := make([]*redis.DurationCmd, len(items))
		_, err = client.Pipelined(qctx, func(pipe redis.Pipeliner) error {
			for i, item := range items {
				typeCmds[i] = pipe.Type(qctx, item.Key)
				ttlCmds[i] = pipe.PTTL(qctx, item.Key)
			}
			return nil
		})
		if err != nil {
			status = "error"
			return nil, redisScanResult{}, fmt.Errorf("查询键元信息失败：%w", err)
		}
		for i := range items {
			items[i].Type = typeCmds[i].Val()
			ttl := ttlCmds[i].Val()
			switch {
			case ttl == -1:
				items[i].Persistent = true
			case ttl >= 0:
				items[i].TTLSeconds = ttl.Seconds()
			}
		}
	}

	count = len(items)
	return nil, redisScanResult{
		Connection:    h.cfg.Connection,
		Pattern:       pattern,
		Keys:          items,
		Count:         count,
		NextCursor:    cursor,
		Finished:      cursor == 0 && !truncated,
		ScannedRounds: rounds,
		Truncated:     truncated,
		DurationMS:    time.Since(start).Milliseconds(),
	}, nil
}

func isAllowedScanType(t string) bool {
	switch t {
	case "string", "hash", "list", "set", "zset", "stream":
		return true
	default:
		return false
	}
}

// --- ops_redis_get ---

type redisGetArgs struct {
	Key     string `json:"key" jsonschema:"要查询的 Redis 键名"`
	Limit   int    `json:"limit,omitempty" jsonschema:"可选：集合类（hash/list/set/zset/stream）最多返回元素数，默认 50，上限 200"`
	Offset  int64  `json:"offset,omitempty" jsonschema:"可选：list/zset 分页起始偏移，默认 0"`
	Reverse *bool  `json:"reverse,omitempty" jsonschema:"可选：zset 是否按 score 从高到低返回，默认 true"`
}

type zsetEntry struct {
	Member any     `json:"member"`
	Score  float64 `json:"score"`
}

type streamEntry struct {
	ID     string         `json:"id"`
	Values map[string]any `json:"values"`
}

type redisGetResult struct {
	Connection string  `json:"connection"`
	Key        string  `json:"key"`
	Exists     bool    `json:"exists"`
	Type       string  `json:"type"`
	TTLSeconds float64 `json:"ttl_seconds,omitempty"`
	Persistent bool    `json:"persistent,omitempty"`
	Length     int64   `json:"length"`
	Value      any     `json:"value,omitempty"`
	Truncated  bool    `json:"truncated"`
	DurationMS int64   `json:"duration_ms"`
}

func (h *mcpHandler) handleRedisGet(ctx context.Context, _ *mcp.CallToolRequest, in redisGetArgs) (*mcp.CallToolResult, redisGetResult, error) {
	start := time.Now()
	status := "ok"
	keyType := ""
	defer func() {
		slog.InfoContext(ctx, "redismcp tool called",
			"tool", h.cfg.ToolPrefix+"redis_get",
			"connection", h.cfg.Connection,
			"key", truncateString(in.Key, 200),
			"type", keyType,
			"status", status,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	}()

	if in.Key == "" {
		status = "rejected"
		return nil, redisGetResult{}, errors.New("key 不能为空")
	}
	if in.Offset < 0 {
		status = "rejected"
		return nil, redisGetResult{}, errors.New("offset 不能小于 0")
	}

	limit := h.clampCollectionLimit(in.Limit)
	reverse := true
	if in.Reverse != nil {
		reverse = *in.Reverse
	}

	client, err := h.resolveClient(ctx)
	if err != nil {
		status = "error"
		return nil, redisGetResult{}, err
	}

	qctx, cancel := context.WithTimeout(ctx, h.cfg.CommandTimeout)
	defer cancel()

	var typeCmd *redis.StatusCmd
	var ttlCmd *redis.DurationCmd
	_, err = client.Pipelined(qctx, func(pipe redis.Pipeliner) error {
		typeCmd = pipe.Type(qctx, in.Key)
		ttlCmd = pipe.PTTL(qctx, in.Key)
		return nil
	})
	if err != nil {
		status = "error"
		return nil, redisGetResult{}, fmt.Errorf("查询键类型与 TTL 失败：%w", err)
	}

	keyType = typeCmd.Val()
	res := redisGetResult{
		Connection: h.cfg.Connection,
		Key:        in.Key,
		Type:       keyType,
	}
	if keyType == "none" {
		res.DurationMS = time.Since(start).Milliseconds()
		return nil, res, nil
	}

	res.Exists = true
	ttl := ttlCmd.Val()
	switch {
	case ttl == -1:
		res.Persistent = true
	case ttl >= 0:
		res.TTLSeconds = ttl.Seconds()
	}

	switch keyType {
	case "string":
		val, err := client.Get(qctx, in.Key).Result()
		if errors.Is(err, redis.Nil) {
			res.Exists = false
			res.Type = "none"
			res.DurationMS = time.Since(start).Milliseconds()
			return nil, res, nil
		}
		if err != nil {
			status = "error"
			return nil, redisGetResult{}, fmt.Errorf("读取 string 值失败：%w", err)
		}
		res.Length = int64(len(val))
		formatted := formatRedisString(val, h.cfg.MaxValueLen)
		if s, ok := formatted.(string); ok && strings.HasSuffix(s, "…(truncated)") {
			res.Truncated = true
		}
		res.Value = formatted

	case "hash":
		length, err := client.HLen(qctx, in.Key).Result()
		if err != nil {
			status = "error"
			return nil, redisGetResult{}, fmt.Errorf("查询 HLEN 失败：%w", err)
		}
		res.Length = length
		out := make(map[string]any, min(int(length), limit))
		var cursor uint64
		for rounds := 0; rounds < h.cfg.MaxScanRounds && len(out) < limit; rounds++ {
			pairs, next, err := client.HScan(qctx, in.Key, cursor, "*", int64(max(limit*2, 100))).Result()
			if err != nil {
				status = "error"
				return nil, redisGetResult{}, fmt.Errorf("HSCAN 失败：%w", err)
			}
			cursor = next
			for i := 0; i+1 < len(pairs); i += 2 {
				if len(out) >= limit {
					res.Truncated = true
					break
				}
				val := formatRedisString(pairs[i+1], h.cfg.MaxValueLen)
				if s, ok := val.(string); ok && strings.HasSuffix(s, "…(truncated)") {
					res.Truncated = true
				}
				out[pairs[i]] = val
			}
			if cursor == 0 {
				break
			}
		}
		if int64(len(out)) < length {
			res.Truncated = true
		}
		res.Value = out

	case "list":
		length, err := client.LLen(qctx, in.Key).Result()
		if err != nil {
			status = "error"
			return nil, redisGetResult{}, fmt.Errorf("查询 LLEN 失败：%w", err)
		}
		res.Length = length
		stop := in.Offset + int64(limit) - 1
		rawItems, err := client.LRange(qctx, in.Key, in.Offset, stop).Result()
		if err != nil {
			status = "error"
			return nil, redisGetResult{}, fmt.Errorf("查询 LRANGE 失败：%w", err)
		}
		items := make([]any, len(rawItems))
		for i, item := range rawItems {
			val := formatRedisString(item, h.cfg.MaxValueLen)
			if s, ok := val.(string); ok && strings.HasSuffix(s, "…(truncated)") {
				res.Truncated = true
			}
			items[i] = val
		}
		if in.Offset+int64(len(rawItems)) < length {
			res.Truncated = true
		}
		res.Value = items

	case "set":
		length, err := client.SCard(qctx, in.Key).Result()
		if err != nil {
			status = "error"
			return nil, redisGetResult{}, fmt.Errorf("查询 SCARD 失败：%w", err)
		}
		res.Length = length
		seen := make(map[string]struct{}, limit)
		items := make([]any, 0, min(int(length), limit))
		var cursor uint64
		for rounds := 0; rounds < h.cfg.MaxScanRounds && len(items) < limit; rounds++ {
			batch, next, err := client.SScan(qctx, in.Key, cursor, "*", int64(max(limit*2, 100))).Result()
			if err != nil {
				status = "error"
				return nil, redisGetResult{}, fmt.Errorf("SSCAN 失败：%w", err)
			}
			cursor = next
			for _, member := range batch {
				if _, ok := seen[member]; ok {
					continue
				}
				if len(items) >= limit {
					res.Truncated = true
					break
				}
				seen[member] = struct{}{}
				val := formatRedisString(member, h.cfg.MaxValueLen)
				if s, ok := val.(string); ok && strings.HasSuffix(s, "…(truncated)") {
					res.Truncated = true
				}
				items = append(items, val)
			}
			if cursor == 0 {
				break
			}
		}
		if int64(len(items)) < length {
			res.Truncated = true
		}
		res.Value = items

	case "zset":
		length, err := client.ZCard(qctx, in.Key).Result()
		if err != nil {
			status = "error"
			return nil, redisGetResult{}, fmt.Errorf("查询 ZCARD 失败：%w", err)
		}
		res.Length = length
		stop := in.Offset + int64(limit) - 1
		var zs []redis.Z
		if reverse {
			zs, err = client.ZRevRangeWithScores(qctx, in.Key, in.Offset, stop).Result()
		} else {
			zs, err = client.ZRangeWithScores(qctx, in.Key, in.Offset, stop).Result()
		}
		if err != nil {
			status = "error"
			return nil, redisGetResult{}, fmt.Errorf("查询 ZSET 区间失败：%w", err)
		}
		entries := make([]zsetEntry, len(zs))
		for i, z := range zs {
			val := formatRedisString(fmt.Sprint(z.Member), h.cfg.MaxValueLen)
			if s, ok := val.(string); ok && strings.HasSuffix(s, "…(truncated)") {
				res.Truncated = true
			}
			entries[i] = zsetEntry{Member: val, Score: z.Score}
		}
		if in.Offset+int64(len(zs)) < length {
			res.Truncated = true
		}
		res.Value = entries

	case "stream":
		length, err := client.XLen(qctx, in.Key).Result()
		if err != nil {
			status = "error"
			return nil, redisGetResult{}, fmt.Errorf("查询 XLEN 失败：%w", err)
		}
		res.Length = length
		msgs, err := client.XRevRangeN(qctx, in.Key, "+", "-", int64(limit)).Result()
		if err != nil {
			status = "error"
			return nil, redisGetResult{}, fmt.Errorf("查询 XREVRANGE 失败：%w", err)
		}
		entries := make([]streamEntry, len(msgs))
		for i, msg := range msgs {
			vals := make(map[string]any, len(msg.Values))
			for fk, fv := range msg.Values {
				val := formatRedisString(fmt.Sprint(fv), h.cfg.MaxValueLen)
				if s, ok := val.(string); ok && strings.HasSuffix(s, "…(truncated)") {
					res.Truncated = true
				}
				vals[fk] = val
			}
			entries[i] = streamEntry{ID: msg.ID, Values: vals}
		}
		if int64(len(msgs)) < length {
			res.Truncated = true
		}
		res.Value = entries

	default:
		res.Value = fmt.Sprintf("<unsupported redis type %q>", keyType)
	}

	res.DurationMS = time.Since(start).Milliseconds()
	return nil, res, nil
}

// --- ops_redis_queue ---

type redisQueueArgs struct {
	Queues      []string `json:"queues" jsonschema:"要观测的队列名列表（如 [\"expay-notify-collection\", \"{notify-collection-order-queue}\"]），最多 50 个"`
	Driver      string   `json:"driver,omitempty" jsonschema:"可选：队列格式，支持 auto（默认自动识别）、laravel-go、laravel-php"`
	Prefix      string   `json:"prefix,omitempty" jsonschema:"可选：Laravel PHP 原生队列的 REDIS_PREFIX（如 expay_database_）；laravel-go 与 Rosetta 队列无前缀"`
	SampleCount int      `json:"sample_count,omitempty" jsonschema:"可选：抽样预览队头任务数，默认 0，上限 5"`
}

type queueJobSample struct {
	ID           string `json:"id,omitempty"`
	Job          string `json:"job,omitempty"`
	Attempts     int64  `json:"attempts,omitempty"`
	DispatchedAt string `json:"dispatched_at,omitempty"`
	Data         any    `json:"data,omitempty"`
}

type queueStats struct {
	Queue           string           `json:"queue"`
	Driver          string           `json:"driver"`
	Pending         int64            `json:"pending"`
	Ready           int64            `json:"ready"`
	Delayed         int64            `json:"delayed"`
	DelayedDue      int64            `json:"delayed_due"`
	Reserved        int64            `json:"reserved"`
	ReservedLapsed  int64            `json:"reserved_lapsed,omitempty"`
	Total           int64            `json:"total"`
	OldestPendingAt string           `json:"oldest_pending_at,omitempty"`
	Samples         []queueJobSample `json:"samples,omitempty"`
}

type redisQueueResult struct {
	Connection string       `json:"connection"`
	Queues     []queueStats `json:"queues"`
	DurationMS int64        `json:"duration_ms"`
}

func (h *mcpHandler) handleRedisQueue(ctx context.Context, _ *mcp.CallToolRequest, in redisQueueArgs) (*mcp.CallToolResult, redisQueueResult, error) {
	start := time.Now()
	status := "ok"
	driver := strings.ToLower(strings.TrimSpace(in.Driver))
	if driver == "" {
		driver = "auto"
	}
	defer func() {
		slog.InfoContext(ctx, "redismcp tool called",
			"tool", h.cfg.ToolPrefix+"redis_queue",
			"connection", h.cfg.Connection,
			"driver", driver,
			"queue_count", len(in.Queues),
			"status", status,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	}()

	if len(in.Queues) == 0 {
		status = "rejected"
		return nil, redisQueueResult{}, errors.New("queues 不能为空")
	}
	if len(in.Queues) > 50 {
		status = "rejected"
		return nil, redisQueueResult{}, errors.New("单次最多查询 50 个队列")
	}
	if driver != "auto" && driver != "laravel-go" && driver != "laravel-php" {
		status = "rejected"
		return nil, redisQueueResult{}, fmt.Errorf("不支持的 driver：%q（仅支持 auto、laravel-go、laravel-php）", driver)
	}

	sampleCount := in.SampleCount
	if sampleCount < 0 {
		sampleCount = 0
	}
	if sampleCount > 5 {
		sampleCount = 5
	}

	client, err := h.resolveClient(ctx)
	if err != nil {
		status = "error"
		return nil, redisQueueResult{}, err
	}

	qctx, cancel := context.WithTimeout(ctx, h.cfg.CommandTimeout)
	defer cancel()

	now := time.Now()
	results := make([]queueStats, 0, len(in.Queues))
	for _, rawName := range in.Queues {
		name := strings.TrimSpace(rawName)
		if name == "" {
			continue
		}

		resolvedDriver := driver
		if resolvedDriver == "auto" {
			detected, err := detectQueueDriver(qctx, client, name, in.Prefix)
			if err != nil {
				status = "error"
				return nil, redisQueueResult{}, fmt.Errorf("探测队列 %q 格式失败：%w", name, err)
			}
			resolvedDriver = detected
		}

		var stat queueStats
		if resolvedDriver == "laravel-go" {
			stat, err = h.inspectLaravelGoQueue(qctx, client, name, now, sampleCount)
		} else {
			stat, err = h.inspectLaravelPHPQueue(qctx, client, name, in.Prefix, now, sampleCount)
		}
		if err != nil {
			status = "error"
			return nil, redisQueueResult{}, fmt.Errorf("统计队列 %q 失败：%w", name, err)
		}
		results = append(results, stat)
	}

	return nil, redisQueueResult{
		Connection: h.cfg.Connection,
		Queues:     results,
		DurationMS: time.Since(start).Milliseconds(),
	}, nil
}

func detectQueueDriver(ctx context.Context, client redis.Client, name, prefix string) (string, error) {
	goBase := "queues:{" + name + "}"
	phpBase := prefix + "queues:" + name

	var goPayloads, goAvail, goDelayed, goReserved *redis.IntCmd
	var phpAvail, phpDelayed, phpReserved *redis.IntCmd
	_, err := client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		goPayloads = pipe.Exists(ctx, goBase+":payloads")
		goAvail = pipe.Exists(ctx, goBase)
		goDelayed = pipe.Exists(ctx, goBase+":delayed")
		goReserved = pipe.Exists(ctx, goBase+":reserved")
		phpAvail = pipe.Exists(ctx, phpBase)
		phpDelayed = pipe.Exists(ctx, phpBase+":delayed")
		phpReserved = pipe.Exists(ctx, phpBase+":reserved")
		return nil
	})
	if err != nil {
		return "", err
	}

	if goPayloads.Val() > 0 {
		return "laravel-go", nil
	}
	if phpAvail.Val()+phpDelayed.Val()+phpReserved.Val() > 0 {
		return "laravel-php", nil
	}
	if goAvail.Val()+goDelayed.Val()+goReserved.Val() > 0 {
		return "laravel-go", nil
	}
	if prefix != "" || (strings.HasPrefix(name, "{") && strings.HasSuffix(name, "}")) {
		return "laravel-php", nil
	}
	return "laravel-go", nil
}

func (h *mcpHandler) inspectLaravelGoQueue(ctx context.Context, client redis.Client, name string, now time.Time, sampleCount int) (queueStats, error) {
	base := "queues:{" + name + "}"
	nowMs := strconv.FormatInt(now.UnixMilli(), 10)

	var readyCmd, delayedTotalCmd, delayedDueCmd, reservedTotalCmd, reservedLapsedCmd *redis.IntCmd
	var firstIDCmd *redis.StringCmd
	var sampleIDsCmd *redis.StringSliceCmd

	_, err := client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		readyCmd = pipe.LLen(ctx, base)
		delayedTotalCmd = pipe.ZCard(ctx, base+":delayed")
		delayedDueCmd = pipe.ZCount(ctx, base+":delayed", "-inf", nowMs)
		reservedTotalCmd = pipe.ZCard(ctx, base+":reserved")
		reservedLapsedCmd = pipe.ZCount(ctx, base+":reserved", "-inf", nowMs)
		firstIDCmd = pipe.LIndex(ctx, base, 0)
		if sampleCount > 0 {
			sampleIDsCmd = pipe.LRange(ctx, base, 0, int64(sampleCount-1))
		}
		return nil
	})
	if err != nil && !errors.Is(err, redis.Nil) {
		return queueStats{}, err
	}

	ready := readyCmd.Val()
	delayedDue := delayedDueCmd.Val()
	delayedFuture := max(delayedTotalCmd.Val()-delayedDue, 0)
	reservedLapsed := reservedLapsedCmd.Val()
	reservedActive := max(reservedTotalCmd.Val()-reservedLapsed, 0)
	pending := ready + delayedDue + reservedLapsed

	stat := queueStats{
		Queue:          name,
		Driver:         "laravel-go",
		Pending:        pending,
		Ready:          ready,
		Delayed:        delayedFuture,
		DelayedDue:     delayedDue,
		Reserved:       reservedActive,
		ReservedLapsed: reservedLapsed,
		Total:          pending + delayedFuture + reservedActive,
	}

	if firstID, err := firstIDCmd.Result(); err == nil && firstID != "" {
		if rawPayload, err := client.HGet(ctx, base+":payloads", firstID).Result(); err == nil {
			var envelope struct {
				DispatchedAt int64 `json:"dispatched_at"`
			}
			if json.Unmarshal([]byte(rawPayload), &envelope) == nil && envelope.DispatchedAt > 0 {
				stat.OldestPendingAt = time.Unix(envelope.DispatchedAt, 0).UTC().Format(time.RFC3339)
			}
		}
	}

	if sampleCount > 0 && sampleIDsCmd != nil {
		ids := sampleIDsCmd.Val()
		if len(ids) > 0 {
			payloadCmds := make([]*redis.StringCmd, len(ids))
			attemptCmds := make([]*redis.StringCmd, len(ids))
			_, err := client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
				for i, id := range ids {
					payloadCmds[i] = pipe.HGet(ctx, base+":payloads", id)
					attemptCmds[i] = pipe.HGet(ctx, base+":attempts", id)
				}
				return nil
			})
			if err != nil && !errors.Is(err, redis.Nil) {
				return queueStats{}, err
			}

			stat.Samples = make([]queueJobSample, 0, len(ids))
			for i, id := range ids {
				sample := queueJobSample{ID: id}
				if rawAtt, err := attemptCmds[i].Result(); err == nil {
					sample.Attempts, _ = strconv.ParseInt(rawAtt, 10, 64)
				}
				if rawPayload, err := payloadCmds[i].Result(); err == nil {
					var envelope struct {
						ID           string          `json:"id"`
						Job          string          `json:"job"`
						DispatchedAt int64           `json:"dispatched_at"`
						Data         json.RawMessage `json:"data"`
					}
					if json.Unmarshal([]byte(rawPayload), &envelope) == nil {
						if envelope.ID != "" {
							sample.ID = envelope.ID
						}
						sample.Job = envelope.Job
						if envelope.DispatchedAt > 0 {
							sample.DispatchedAt = time.Unix(envelope.DispatchedAt, 0).UTC().Format(time.RFC3339)
						}
						if len(envelope.Data) > 0 {
							sample.Data = formatRedisString(string(envelope.Data), h.cfg.MaxValueLen)
						}
					} else {
						sample.Data = formatRedisString(rawPayload, h.cfg.MaxValueLen)
					}
				}
				stat.Samples = append(stat.Samples, sample)
			}
		}
	}

	return stat, nil
}

func (h *mcpHandler) inspectLaravelPHPQueue(ctx context.Context, client redis.Client, name, prefix string, now time.Time, sampleCount int) (queueStats, error) {
	base := prefix + "queues:" + name
	nowSec := strconv.FormatInt(now.Unix(), 10)

	var readyCmd, delayedTotalCmd, delayedDueCmd, reservedCmd *redis.IntCmd
	var samplePayloadsCmd *redis.StringSliceCmd

	_, err := client.Pipelined(ctx, func(pipe redis.Pipeliner) error {
		readyCmd = pipe.LLen(ctx, base)
		delayedTotalCmd = pipe.ZCard(ctx, base+":delayed")
		delayedDueCmd = pipe.ZCount(ctx, base+":delayed", "-inf", nowSec)
		reservedCmd = pipe.ZCard(ctx, base+":reserved")
		if sampleCount > 0 {
			samplePayloadsCmd = pipe.LRange(ctx, base, 0, int64(sampleCount-1))
		}
		return nil
	})
	if err != nil && !errors.Is(err, redis.Nil) {
		return queueStats{}, err
	}

	ready := readyCmd.Val()
	delayedDue := delayedDueCmd.Val()
	delayedFuture := max(delayedTotalCmd.Val()-delayedDue, 0)
	reserved := reservedCmd.Val()
	pending := ready + delayedDue

	stat := queueStats{
		Queue:      name,
		Driver:     "laravel-php",
		Pending:    pending,
		Ready:      ready,
		Delayed:    delayedFuture,
		DelayedDue: delayedDue,
		Reserved:   reserved,
		Total:      pending + delayedFuture + reserved,
	}

	if sampleCount > 0 && samplePayloadsCmd != nil {
		raws := samplePayloadsCmd.Val()
		if len(raws) > 0 {
			stat.Samples = make([]queueJobSample, 0, len(raws))
			for _, raw := range raws {
				var envelope struct {
					UUID        string `json:"uuid"`
					ID          string `json:"id"`
					DisplayName string `json:"displayName"`
					Job         string `json:"job"`
					Attempts    int64  `json:"attempts"`
				}
				sample := queueJobSample{}
				if json.Unmarshal([]byte(raw), &envelope) == nil {
					sample.ID = envelope.UUID
					if sample.ID == "" {
						sample.ID = envelope.ID
					}
					sample.Job = envelope.DisplayName
					if sample.Job == "" {
						sample.Job = envelope.Job
					}
					sample.Attempts = envelope.Attempts
				} else {
					sample.Data = formatRedisString(raw, h.cfg.MaxValueLen)
				}
				stat.Samples = append(stat.Samples, sample)
			}
		}
	}

	return stat, nil
}

// --- ops_redis_exec ---

type redisExecArgs struct {
	Command string   `json:"command" jsonschema:"要执行的单条只读白名单 Redis 命令（如 ZCOUNT、ZRANGEBYSCORE、MGET、LLEN、HLEN、TTL 等）"`
	Args    []string `json:"args,omitempty" jsonschema:"可选：命令参数列表"`
	Limit   int      `json:"limit,omitempty" jsonschema:"可选：数组/Map 结果最多返回元素数，默认 50，上限 200"`
}

type redisExecResult struct {
	Connection string `json:"connection"`
	Command    string `json:"command"`
	Exists     bool   `json:"exists"`
	Value      any    `json:"value,omitempty"`
	Truncated  bool   `json:"truncated"`
	DurationMS int64  `json:"duration_ms"`
}

func (h *mcpHandler) handleRedisExec(ctx context.Context, _ *mcp.CallToolRequest, in redisExecArgs) (*mcp.CallToolResult, redisExecResult, error) {
	start := time.Now()
	status := "ok"
	cmdName := strings.ToUpper(strings.TrimSpace(in.Command))
	var truncated bool
	defer func() {
		slog.InfoContext(ctx, "redismcp tool called",
			"tool", h.cfg.ToolPrefix+"redis_exec",
			"connection", h.cfg.Connection,
			"command", cmdName,
			"arg_count", len(in.Args),
			"status", status,
			"truncated", truncated,
			"duration_ms", time.Since(start).Milliseconds(),
		)
	}()

	if err := checkReadOnlyCommand(cmdName, in.Args); err != nil {
		status = "rejected"
		return nil, redisExecResult{}, err
	}

	limit := h.clampCollectionLimit(in.Limit)
	client, err := h.resolveClient(ctx)
	if err != nil {
		status = "error"
		return nil, redisExecResult{}, err
	}

	qctx, cancel := context.WithTimeout(ctx, h.cfg.CommandTimeout)
	defer cancel()

	cmdArgs := make([]any, 0, len(in.Args)+1)
	cmdArgs = append(cmdArgs, cmdName)
	for _, arg := range in.Args {
		cmdArgs = append(cmdArgs, arg)
	}

	raw, err := client.Do(qctx, cmdArgs...).Result()
	if errors.Is(err, redis.Nil) {
		return nil, redisExecResult{
			Connection: h.cfg.Connection,
			Command:    cmdName,
			Exists:     false,
			DurationMS: time.Since(start).Milliseconds(),
		}, nil
	}
	if err != nil {
		status = "error"
		return nil, redisExecResult{}, fmt.Errorf("执行 Redis 命令 %s 失败：%w", cmdName, err)
	}

	formatted, trunc := formatRedisReply(raw, limit, h.cfg.MaxValueLen)
	truncated = trunc
	return nil, redisExecResult{
		Connection: h.cfg.Connection,
		Command:    cmdName,
		Exists:     true,
		Value:      formatted,
		Truncated:  truncated,
		DurationMS: time.Since(start).Milliseconds(),
	}, nil
}

// checkReadOnlyCommand 校验命令名及受限子命令属于只读白名单。
func checkReadOnlyCommand(cmd string, args []string) error {
	if cmd == "" {
		return errors.New("command 不能为空")
	}
	if !allowedReadOnlyCommands[cmd] {
		return fmt.Errorf("不支持 %s 命令，只允许执行只读白名单命令", cmd)
	}
	if subs, restricted := allowedSubcommands[cmd]; restricted {
		if len(args) == 0 {
			return fmt.Errorf("%s 命令缺少子命令参数", cmd)
		}
		sub := strings.ToUpper(strings.TrimSpace(args[0]))
		if !subs[sub] {
			return fmt.Errorf("不支持 %s %s 子命令，只允许执行只读子命令", cmd, sub)
		}
	}
	return nil
}

func isSafeToken(s string) bool {
	for _, r := range s {
		if !((r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '_' || r == '-') {
			return false
		}
	}
	return true
}
