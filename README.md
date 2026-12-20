# laravel-go-redismcp

基于 [Laravel for Go](https://go.laravel.com) 的只读 Redis / Valkey MCP 扩展包：通过 Streamable HTTP（默认 `/ops/redis/mcp`）向 AI Agent 提供只读实例信息、非阻塞游标扫描、按类型键值读取、Laravel PHP / Go 队列观测以及白名单只读命令执行工具。

## 特性

- **零驱动侵入**：复用宿主应用已配置的 `go.laravel.com/redis` 连接，兼容单机 Redis、主从、Redis Cluster 与 AWS ElastiCache Serverless for Valkey。
- **独立只读命名连接**：可通过 `redismcp.ConfigureReadOnly` 使用独立的只读 ACL 账号（`OPS_REDIS_URL`），未配置时自动回退到宿主应用 `default` 连接。
- **多层只读与防大键保护**：静态 Bearer Token 鉴权（未配置令牌时返回 `404`）、严格只读命令白名单、单次超时保护、SCAN 轮数与集合元素上限、长字符串截断。
- **Laravel PHP / Go 队列观测**：原生识别 Laravel Go / Rosetta（6-key 结构）与 Laravel PHP 原生 Redis 队列，输出 `pending`、`delayed`、`reserved` 与队头抽样。
- **支持按项目扩展工具**：通过 `RegisterTools` 回调在同一个 MCP Server 上追加业务专属只读排障工具。

## 安装与接入

```go
package bootstrap

import (
	dbmcp "github.com/runforyou-ai/laravel-go-dbmcp"
	redismcp "github.com/runforyou-ai/laravel-go-redismcp"
	laravel "go.laravel.com"
	"go.laravel.com/config"
)

func Options() laravel.Options {
	return laravel.Options{
		Configure: func(cfg *config.Config, env *config.Env) {
			dbmcp.ConfigureReadOnly(cfg, env)
			redismcp.ConfigureReadOnly(cfg, env)
		},
		Packages: []laravel.Package{
			dbmcp.New(),
			redismcp.New(),
		},
	}
}
```

## 环境变量

| 变量 | 说明 |
| :--- | :--- |
| `OPS_REDIS_TOKEN` | 访问 `/ops/redis/mcp` 所需的静态 Bearer Token；留空时端点返回 `404` |
| `OPS_REDIS_URL` | 可选的独立只读 Redis / Valkey URL（推荐配置只读 ACL 账号）；留空时回退到 `default` 连接 |
| `OPS_REDIS_DB` | 可选：覆盖 `redismcp` 命名连接的逻辑库编号 |

### Valkey / Redis 7+ 创建只读 ACL 账号示例

```text
ACL SETUSER ops_ro on >replace-me ~* +@read -@dangerous -@write -@admin +ping +info +dbsize +scan +type +ttl +pttl +object|encoding +object|idletime +object|freq +object|refcount +cluster|info +cluster|slots +cluster|nodes +cluster|keyslot
```

## 内置 MCP 工具

- `ops_redis_info`：检查 PING 耗时、当前逻辑库 `DBSIZE` 与 `INFO` 指标（支持按 `section` 筛选）。
- `ops_redis_scan`：使用非阻塞 `SCAN` 游标按 `pattern` 与可选 `type` 扫描键列表，支持翻页与附带类型/TTL 元信息。
- `ops_redis_get`：自动按 `string`/`hash`/`list`/`set`/`zset`/`stream` 类型只读返回长度、TTL 与截断后的内容。
- `ops_redis_queue`：观测 Laravel Go / Rosetta 与 Laravel PHP 原生队列的 `ready`/`pending`/`delayed`/`delayed_due`/`reserved` 数量，并支持队头任务样本预览。
- `ops_redis_exec`：在严格只读命令白名单下执行单条 Redis 命令（如 `ZCOUNT`、`ZRANGEBYSCORE`、`MGET`、`LLEN`、`HLEN`、`TTL` 等），自动截断大结果集。
