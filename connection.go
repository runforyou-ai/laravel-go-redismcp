package redismcp

import (
	"slices"
	"strings"

	"go.laravel.com/config"
)

const (
	// DefaultConnectionName 是 ConfigureReadOnly 注册的 Laravel 命名只读 Redis 连接名。
	DefaultConnectionName = "redismcp"
	// DefaultRedisURLEnv 是只读 Redis URL 的默认环境变量名。
	DefaultRedisURLEnv = "OPS_REDIS_URL"
	// DefaultRedisDBEnv 是只读 Redis 逻辑库编号的默认环境变量名。
	DefaultRedisDBEnv = "OPS_REDIS_DB"
)

// ReadOnlyOptions 控制只读 Redis 命名连接的配置参数。
type ReadOnlyOptions struct {
	ConnectionName string // 注册到 config.Redis.Connections 的连接名，默认 "redismcp"
	URLEnv         string // 读取只读 Redis URL 的环境变量名，默认 "OPS_REDIS_URL"
	DBEnv          string // 读取可选逻辑库编号的环境变量名，默认 "OPS_REDIS_DB"
}

// DefaultReadOnlyOptions 返回只读 Redis 连接配置的默认值。
func DefaultReadOnlyOptions() ReadOnlyOptions {
	return ReadOnlyOptions{
		ConnectionName: DefaultConnectionName,
		URLEnv:         DefaultRedisURLEnv,
		DBEnv:          DefaultRedisDBEnv,
	}
}

// ConfigureReadOnly 直接传给 laravel.Options.Configure，注册默认只读命名连接（"redismcp"）。
// 优先使用 OPS_REDIS_URL，未设置时回退到 cfg.Redis.Connections["default"]；均为空时不注册。
func ConfigureReadOnly(cfg *config.Config, env *config.Env) {
	Configure()(cfg, env)
}

// Configure 返回用于 laravel.Options.Configure 的只读 Redis 连接配置函数。
func Configure(configure ...func(*ReadOnlyOptions)) func(cfg *config.Config, env *config.Env) {
	opts := DefaultReadOnlyOptions()
	for _, fn := range configure {
		if fn != nil {
			fn(&opts)
		}
	}
	if strings.TrimSpace(opts.ConnectionName) == "" {
		opts.ConnectionName = DefaultConnectionName
	}
	if strings.TrimSpace(opts.URLEnv) == "" {
		opts.URLEnv = DefaultRedisURLEnv
	}
	if strings.TrimSpace(opts.DBEnv) == "" {
		opts.DBEnv = DefaultRedisDBEnv
	}

	return func(cfg *config.Config, env *config.Env) {
		rawURL := ""
		if env != nil {
			rawURL = strings.TrimSpace(env.String(opts.URLEnv, ""))
		}

		var conn config.RedisConnection
		if rawURL != "" {
			conn = config.RedisConnection{URL: rawURL}
		} else if def, ok := cfg.Redis.Connections["default"]; ok && (strings.TrimSpace(def.URL) != "" || len(def.Cluster) > 0) {
			conn = config.RedisConnection{
				URL:     def.URL,
				DB:      def.DB,
				Cluster: slices.Clone(def.Cluster),
			}
		} else {
			return
		}

		if env != nil && len(conn.Cluster) == 0 {
			if _, ok := env.Lookup(opts.DBEnv); ok {
				conn.DB = env.Int(opts.DBEnv, conn.DB)
			}
		}

		if cfg.Redis.Connections == nil {
			cfg.Redis.Connections = map[string]config.RedisConnection{}
		}
		cfg.Redis.Connections[opts.ConnectionName] = conn
	}
}
