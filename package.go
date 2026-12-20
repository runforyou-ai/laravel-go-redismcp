// Package redismcp 为 Laravel Go 应用提供基于 go.laravel.com/redis 的只读 Redis / Valkey MCP 扩展包。
//
// 在 bootstrap/app.go 中安装扩展包：
//
//	laravel.Options{
//		Packages: []laravel.Package{
//			redismcp.New(),
//		},
//	}
package redismcp

import (
	"context"
	"crypto/subtle"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strings"
	"sync"
	"time"

	"github.com/modelcontextprotocol/go-sdk/mcp"
	laravel "go.laravel.com"
	"go.laravel.com/config"
	"go.laravel.com/routing"
)

const (
	DefaultPath      = "/ops/redis/mcp"
	DefaultRouteName = "ops.redis.mcp"
	DefaultTokenEnv  = "OPS_REDIS_TOKEN"
	DefaultPrefix    = "ops_"

	defaultCommandTimeout    = 3 * time.Second
	defaultScanLimit         = 50
	defaultMaxScanLimit      = 200
	defaultScanRounds        = 10
	defaultCollectionLimit   = 50
	defaultMaxCollectionRows = 200
	defaultMaxValueLen       = 500
)

// Config 定义 redismcp 扩展包的路由、鉴权、连接选择、超时、扫描与截断选项。
type Config struct {
	Name               string              // MCP Server 名称，留空时默认 "<APP_NAME>-redismcp"
	Instructions       string              // MCP Server 使用说明
	Path               string              // 注册的裸路由路径，默认 "/ops/redis/mcp"
	RouteName          string              // 路由名称，默认 "ops.redis.mcp"
	TokenEnv           string              // 读取静态 Bearer 令牌的环境变量名，默认 "OPS_REDIS_TOKEN"
	Token              string              // 显式指定的静态 Bearer 令牌；非空时优先于 TokenEnv
	Connection         string              // Laravel 命名 Redis 连接名；留空时优先使用 "redismcp"，未注册则回退 "default"
	ToolPrefix         string              // 内置工具名前缀，默认 "ops_"
	CommandTimeout     time.Duration       // 单次命令超时，默认 3s
	DefaultScanLimit   int                 // SCAN 默认返回键数量，默认 50
	MaxScanLimit       int                 // SCAN 单次允许返回键数量上限，默认 200
	MaxScanRounds      int                 // 单次 SCAN 最多执行游标轮数，默认 10
	DefaultCollection  int                 // 集合类读取与命令默认返回元素上限，默认 50
	MaxCollectionLimit int                 // 集合类读取与命令硬性元素上限，默认 200
	MaxValueLen        int                 // 单个字符串值截断字符数，默认 500
	RegisterTools      func(s *mcp.Server) // 可选回调：向同一个 MCP Server 注册项目自定义只读工具
}

// DefaultConfig 返回 redismcp 扩展包的默认配置。
func DefaultConfig() Config {
	return Config{
		Instructions:       "只读 Redis / Valkey 排障工具集：可查看实例信息、安全游标扫描键、按类型读取键值、观测 Laravel PHP/Go 队列积压与执行白名单只读命令。",
		Path:               DefaultPath,
		RouteName:          DefaultRouteName,
		TokenEnv:           DefaultTokenEnv,
		ToolPrefix:         DefaultPrefix,
		CommandTimeout:     defaultCommandTimeout,
		DefaultScanLimit:   defaultScanLimit,
		MaxScanLimit:       defaultMaxScanLimit,
		MaxScanRounds:      defaultScanRounds,
		DefaultCollection:  defaultCollectionLimit,
		MaxCollectionLimit: defaultMaxCollectionRows,
		MaxValueLen:        defaultMaxValueLen,
	}
}

// Validate 校验 Config 字段取值是否合法。
func (c Config) Validate() error {
	if !strings.HasPrefix(c.Path, "/") {
		return fmt.Errorf("redismcp: Path 必须以 / 开头，实际为 %q", c.Path)
	}
	if c.CommandTimeout <= 0 {
		return fmt.Errorf("redismcp: CommandTimeout 必须大于 0，实际为 %s", c.CommandTimeout)
	}
	if c.DefaultScanLimit <= 0 {
		return fmt.Errorf("redismcp: DefaultScanLimit 必须大于 0，实际为 %d", c.DefaultScanLimit)
	}
	if c.MaxScanLimit < c.DefaultScanLimit {
		return fmt.Errorf("redismcp: MaxScanLimit (%d) 不能小于 DefaultScanLimit (%d)", c.MaxScanLimit, c.DefaultScanLimit)
	}
	if c.MaxScanRounds <= 0 {
		return fmt.Errorf("redismcp: MaxScanRounds 必须大于 0，实际为 %d", c.MaxScanRounds)
	}
	if c.DefaultCollection <= 0 {
		return fmt.Errorf("redismcp: DefaultCollection 必须大于 0，实际为 %d", c.DefaultCollection)
	}
	if c.MaxCollectionLimit < c.DefaultCollection {
		return fmt.Errorf("redismcp: MaxCollectionLimit (%d) 不能小于 DefaultCollection (%d)", c.MaxCollectionLimit, c.DefaultCollection)
	}
	if c.MaxValueLen <= 0 {
		return fmt.Errorf("redismcp: MaxValueLen 必须大于 0，实际为 %d", c.MaxValueLen)
	}
	return nil
}

// Package 向 Laravel Go 应用注册只读 Redis MCP 裸路由与服务实例。
type Package struct {
	configure []func(cfg *Config)

	mu      sync.RWMutex
	cfg     Config
	handler http.Handler
}

// New 创建 redismcp 扩展包实例；可选的 configure 回调会依次覆盖默认配置。
func New(configure ...func(cfg *Config)) *Package {
	return &Package{configure: configure}
}

// Register 解析配置、校验 Redis 连接并向应用注册无状态 Streamable HTTP MCP 处理器。
func (p *Package) Register(app *laravel.Registrar) error {
	cfg := DefaultConfig()
	for _, change := range p.configure {
		if change != nil {
			change(&cfg)
		}
	}

	if cfg.Token == "" && strings.TrimSpace(cfg.TokenEnv) != "" && app.Env() != nil {
		cfg.Token = strings.TrimSpace(app.Env().String(cfg.TokenEnv, ""))
	}
	if strings.TrimSpace(cfg.Name) == "" {
		appName := ""
		if appCfg := app.Config(); appCfg != nil {
			appName = strings.TrimSpace(appCfg.App.Name)
		}
		if appName != "" {
			cfg.Name = appName + "-redismcp"
		} else {
			cfg.Name = "laravel-redismcp"
		}
	}
	if err := cfg.Validate(); err != nil {
		return err
	}

	connName, err := resolveConnectionName(cfg.Connection, app.Config())
	if err != nil {
		return err
	}
	cfg.Connection = connName

	h := newMCPHandler(cfg)

	p.mu.Lock()
	p.cfg = cfg
	p.handler = h
	p.mu.Unlock()

	app.Services(p)
	app.Bare(func(route *routing.Router, _ *config.Config) {
		route.Handle(cfg.Path, h).Name(cfg.RouteName)
	})

	return nil
}

// From 从 ctx 中取出已注册的 *Package 实例。
func From(ctx context.Context) *Package {
	return laravel.ServicesOf[*Package](ctx)
}

// Config 返回当前生效配置的一份副本。
func (p *Package) Config() Config {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.cfg
}

// Handler 返回已装配的 MCP HTTP 处理器。
func (p *Package) Handler() http.Handler {
	p.mu.RLock()
	defer p.mu.RUnlock()
	return p.handler
}

// resolveConnectionName 解析实际使用的 Redis 连接名；未指定时优先使用 "redismcp"，否则回退 "default"。
func resolveConnectionName(requested string, appCfg *config.Config) (string, error) {
	req := strings.TrimSpace(requested)
	if appCfg == nil {
		if req != "" {
			return "", errors.New("redismcp: 应用配置为空，无法解析命名 Redis 连接")
		}
		return "default", nil
	}

	if req != "" {
		if _, ok := appCfg.Redis.Connections[req]; !ok {
			return "", fmt.Errorf("redismcp: 未在 config.Redis.Connections 中找到连接 %q", req)
		}
		return req, nil
	}

	if _, ok := appCfg.Redis.Connections[DefaultConnectionName]; ok {
		return DefaultConnectionName, nil
	}
	if _, ok := appCfg.Redis.Connections["default"]; ok {
		return "default", nil
	}
	return "", errors.New("redismcp: config.Redis.Connections 中未配置默认 Redis 连接")
}

// mcpHandler 负责静态 Bearer Token 鉴权并将合法请求交给 MCP Streamable HTTP 服务。
type mcpHandler struct {
	cfg Config
	sdk http.Handler
}

func newMCPHandler(cfg Config) *mcpHandler {
	h := &mcpHandler{cfg: cfg}

	logger := slog.New(sdkWarnHandler{attrs: []slog.Attr{slog.String("component", "redismcp")}})
	srv := mcp.NewServer(&mcp.Implementation{
		Name:    cfg.Name,
		Version: "1.0.0",
	}, &mcp.ServerOptions{
		Instructions: cfg.Instructions,
		Logger:       logger,
	})

	readOnly := &mcp.ToolAnnotations{ReadOnlyHint: true}

	mcp.AddTool(srv, &mcp.Tool{
		Name:        cfg.ToolPrefix + "redis_info",
		Title:       "查看 Redis / Valkey 实例信息",
		Description: "检查实例连通耗时、当前逻辑库键数量（DBSIZE）以及 INFO 指标（支持按 section 筛选，如 server/memory/clients/stats/keyspace/cluster）。",
		Annotations: readOnly,
	}, h.handleRedisInfo)

	mcp.AddTool(srv, &mcp.Tool{
		Name:        cfg.ToolPrefix + "redis_scan",
		Title:       "游标扫描 Redis 键列表",
		Description: "使用非阻塞 SCAN 游标按 pattern（默认 *）和可选 type 安全扫描键清单，支持翻页与附带类型/TTL 元信息。",
		Annotations: readOnly,
	}, h.handleRedisScan)

	mcp.AddTool(srv, &mcp.Tool{
		Name:        cfg.ToolPrefix + "redis_get",
		Title:       "按类型只读查看键值",
		Description: "自动识别 string/hash/list/set/zset/stream 类型并只读返回长度、TTL 与受限截断的内容，防止大键撑爆内存。",
		Annotations: readOnly,
	}, h.handleRedisGet)

	mcp.AddTool(srv, &mcp.Tool{
		Name:        cfg.ToolPrefix + "redis_queue",
		Title:       "查看 Redis 队列积压状态",
		Description: "只读统计 Laravel Go / Rosetta（6-key 结构）或 Laravel PHP 原生 Redis 队列的 pending、delayed、reserved 数量，支持队头样本预览。",
		Annotations: readOnly,
	}, h.handleRedisQueue)

	mcp.AddTool(srv, &mcp.Tool{
		Name:        cfg.ToolPrefix + "redis_exec",
		Title:       "执行只读白名单 Redis 命令",
		Description: "在严格只读命令白名单、超时与截断保护下执行单条 Redis 只读命令（如 ZCOUNT、ZRANGEBYSCORE、MGET、LLEN、HLEN、TTL 等）。",
		Annotations: readOnly,
	}, h.handleRedisExec)

	if cfg.RegisterTools != nil {
		cfg.RegisterTools(srv)
	}

	h.sdk = mcp.NewStreamableHTTPHandler(func(*http.Request) *mcp.Server {
		return srv
	}, &mcp.StreamableHTTPOptions{
		Stateless:                  true,
		JSONResponse:               true,
		Logger:                     logger,
		DisableLocalhostProtection: true,
	})

	return h
}

// ServeHTTP 在未配置令牌时返回 404，令牌缺失或不匹配返回 401，校验通过后转发给 MCP SDK。
func (h *mcpHandler) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if h.cfg.Token == "" {
		http.NotFound(w, r)
		return
	}

	w.Header().Set("Cache-Control", "no-store")
	token := bearerToken(r.Header.Get("Authorization"))
	if token == "" || subtle.ConstantTimeCompare([]byte(token), []byte(h.cfg.Token)) != 1 {
		w.Header().Set("WWW-Authenticate", "Bearer")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(http.StatusUnauthorized)
		_, _ = w.Write([]byte(`{"error":"unauthorized"}`))
		return
	}

	h.sdk.ServeHTTP(w, r)
}

// bearerToken 从 Authorization 请求头中提取 Bearer 令牌。
func bearerToken(header string) string {
	scheme, token, ok := strings.Cut(strings.TrimSpace(header), " ")
	if !ok || !strings.EqualFold(scheme, "Bearer") {
		return ""
	}
	return strings.TrimSpace(token)
}

// sdkWarnHandler 仅转发 MCP SDK 的 WARN 及以上日志，过滤无状态短连接的 INFO 会话日志。
type sdkWarnHandler struct {
	attrs  []slog.Attr
	groups []string
}

func (sdkWarnHandler) Enabled(ctx context.Context, level slog.Level) bool {
	return level >= slog.LevelWarn && slog.Default().Handler().Enabled(ctx, level)
}

func (h sdkWarnHandler) Handle(ctx context.Context, record slog.Record) error {
	if record.Level < slog.LevelWarn {
		return nil
	}
	target := slog.Default().Handler()
	for _, g := range h.groups {
		target = target.WithGroup(g)
	}
	return target.WithAttrs(h.attrs).Handle(ctx, record)
}

func (h sdkWarnHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	merged := make([]slog.Attr, 0, len(h.attrs)+len(attrs))
	merged = append(merged, h.attrs...)
	merged = append(merged, attrs...)
	return sdkWarnHandler{attrs: merged, groups: h.groups}
}

func (h sdkWarnHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	merged := make([]string, 0, len(h.groups)+1)
	merged = append(merged, h.groups...)
	merged = append(merged, name)
	return sdkWarnHandler{attrs: h.attrs, groups: merged}
}
