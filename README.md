# Yu

> 疏而不堵，因果自驱。

[English](README.en.md) | 简体中文

Yu 是一个类型驱动的 Go HTTP 框架。

你只写不带锁的纯函数——原子技能（atomic skill）。把函数交给路由层，引擎在启动期根据参数与返回值类型自动编排拓扑：**无依赖的技能自动多核并行，同 Key 的写操作自动分片排队**。没有中间件，没有 service / controller 的界线，也没有手写的并发胶水。

- 路由处理逻辑 = 一组普通函数，因果由 **Go 类型**决定
- 默认按依赖就绪顺序调度，跨 wave 的独立分支也可以并行推进
- 每种数据类型只有一个生产者，因果不会含糊
- `Response` 是终止信号而非数据：同 wave 最多一个生产者，允许跨 wave 早退
- 单个技能 panic 只影响当前请求，不会带崩进程或分片队列
- 启动期编译：歧义因果、不可达依赖、非法签名直接失败

## 名字的由来

Yu 取自「大禹治水」。大禹治水不靠筑坝硬堵，而是疏浚河道，让水自己找到去处。这个框架遵循同一原则：不靠中间件、锁和胶水代码去堵住并发，而是把函数之间的因果交给 Go 类型，由引擎在启动期梳理成拓扑，让请求自己流过去。

> 疏而不堵，因果自驱。——Yu（大禹）

要求 Go 1.22+。

## 安装

```bash
go get github.com/Okysu/Yu
```

## 文档与示例

- [快速开始](docs/quickstart.md)（English）
- [进阶用法](docs/advanced.md)（English）
- [API 参考](docs/api.md)（English）
- [基准测试](docs/benchmarks.md)（English）
- 可运行示例：[`examples/quickstart`](examples/quickstart)、[`examples/advanced`](examples/advanced)、[`examples/middleware`](examples/middleware)、[`examples/sse`](examples/sse)

## 快速开始

```go
package main

import (
	"database/sql"
	"time"

	yu "github.com/Okysu/Yu"
)

type User struct {
	ID   int
	Name string
}

type Stats struct {
	Orders int
}

func LoadUser(db *sql.DB, req yu.Request) (User, error) {
	// SELECT ... WHERE id = req.Param("id")
	return User{}, nil
}

func LoadStats(db *sql.DB, req yu.Request) (Stats, error) {
	// SELECT ...
	return Stats{}, nil
}

func Render(u User, s Stats) yu.Response {
	return yu.JSON(200, map[string]any{"user": u, "stats": s})
}

func main() {
	db, _ := sql.Open("postgres", "dsn")

	e := yu.New()
	e.Provide(db)

	e.GET("/users/:id",
		yu.WithTimeout(2*time.Second),
		LoadUser,  // wave 0
		LoadStats, // wave 0，与 LoadUser 并发
		Render,    // wave 1，依赖 User + Stats
	)

	e.Run(":8080")
}
```

`LoadUser` 与 `LoadStats` 都只依赖 `*sql.DB` 和 `yu.Request`，因此进入同一个 wave 并发执行；`Render` 依赖两者产出的类型，自动进入下一个 wave。你不需要声明依赖、启动 goroutine 或加锁。

## 生产配置

`yu.New()` 保留原有默认值。框架错误使用纯文本，请求体大小和执行时间都不设上限，指标采集默认关闭。下面的示例将上限设为 1 MiB 和 2 秒。

```go
e := yu.NewWithConfig(yu.Config{
    ErrorHandler:  yu.JSONErrorHandler,
    BodyLimit:     1 << 20,
    Timeout:       2 * time.Second,
    EnableMetrics: true,
})

api := e.Group("/api", yu.RequireAuthBeforeBody(authenticate))
api.POST("/jobs/:id",
    yu.PartitionBy(func(r yu.Request) string { return r.Param("id") }, 8),
    yu.WithPartitionQueue(32, true),
    submitJob,
)
```

- `authenticate` 返回 `(Identity, error)`，只依赖请求、上下文或单例。鉴权成功后才运行其余技能。业务函数可以直接接收 `Identity`。拒绝访问时返回带 401 或 403 的 `*yu.HTTPError`。若身份为 nil，框架会拒绝请求。
- 示例用 `RequireAuthBeforeBody` 检查请求头，成功后才读取请求体、计算分片键。鉴权需要读取正文时可用 `RequireAuth`，它在读取请求体和分片排队之后执行。两种方式在同一路由上只能选一种。
- `yu.JSONErrorHandler` 会将框架错误格式化为 `{"status":401,"error":"Unauthorized"}`。可以自定义格式，避免把内部错误写入客户端响应。
- `WithBodyLimit` 和 `WithTimeout` 可逐路由覆盖默认值，设为 0 可关闭对应限制。默认从读完请求体开始计时，覆盖排队和执行。使用 `RequireAuthBeforeBody` 时从鉴权开始计时，读取正文也会消耗预算。用 `http.Server` 的 `ReadHeaderTimeout`、`ReadTimeout`、`WriteTimeout` 和 `IdleTimeout` 限制网络读写。
- `e.Metrics()` 按路由模板返回调用数、错误率、平均与最大耗时、各节点统计和分片队列积压。路由与节点分别按最近 1,024 次已完成调用计算 P95 和 P99。指标只在进程内累计，框架不会自动公开 HTTP 端点。请保护对指标的访问。
- 所有 Raw 路由都绕过分组鉴权和 DAG 配置。需要单独保护这类处理器。
- 停机时调用 `e.Shutdown(ctx)` 停止接收新请求并等待任务排空。若自行创建了 `http.Server`，先调用 `srv.Shutdown(ctx)`。超时只结束等待，仍在运行的技能需要主动响应上下文取消。

[可运行的生产配置示例](examples/production/main.go) 包含受保护的指标接口和信号处理。设置本地环境变量 `YU_DEMO_TOKEN` 后运行 `go run ./examples/production`，请求时使用 `Authorization: Bearer <token>`。示例只监听 `127.0.0.1:8080`。

## 核心概念

### 原子技能

一个技能就是一个普通函数：

```go
func LoadUser(db *sql.DB, req yu.Request) (User, error)
```

- 入参从类型黑板（blackboard）解析：`yu.Request`、`context.Context`、全局单例、上游技能产出
- 返回值写入黑板供下游使用；`error` 必须是最后一个返回值，非 nil 时中止整条流水线
- 返回非零 `yu.Response` 即终止路由并作为响应

### 执行模型

1. **编译期**根据输入和输出类型建立依赖关系，按拓扑深度划分 wave，供校验和调试使用。
2. **运行期**默认在技能的上游全部完成后就调度它。若 A 和 B 同时开始，C 只依赖 B，B 完成后 C 就能与 A 并行。需要 A 和 C 的汇合节点仍会等两者都完成。
3. **单赋值**：同一数据类型只允许一个技能生产。需要「加工后的值」就定义新类型——类型的身份就是因果的身份
4. **终止信号** `yu.Response` 只能作为输出。同一 wave 最多有一个响应生产者。跨 wave 的响应生产者按层次执行，前一个返回零值才会放行下一个。

### 分片调度

同 Key 的写操作需要串行时，显式声明：

```go
func ParseOrder(req yu.Request) (Order, error) { /* ... */ }
func SaveOrder(db *sql.DB, o Order) yu.Response { /* ... */ }

e.POST("/orders/:id",
	yu.PartitionBy(func(req yu.Request) string {
		return req.Param("id")
	}),
	ParseOrder,
	SaveOrder,
)
```

相同 key 的请求固定到同一条 lane 串行执行，不同 key 并行。排队与执行期间都响应 context 取消，超时不会被积压的队列无限拉长。

### 全局单例

```go
e.Provide(db, logger) // 按具体类型注入
```

在 `Run` 之前注册；重复类型或 typed-nil 会在启动期 panic。

## Request 访问器

| 方法 | 说明 |
|---|---|
| `req.Param("id")` | 路径参数（`:id` / `*filepath`） |
| `req.QueryDefault("q", "def")` | 查询参数首值，缺失时取默认值 |
| `req.Get("Content-Type")` | 请求头首值（大小写不敏感） |
| `req.Body()` | 原始请求体（只读契约） |
| `req.BindJSON(&dst)` | 按 JSON 解析请求体 |
| `req.Context` | 带超时/取消信号的 context |

容器字段是私有的，只提供只读访问器，避免并发技能互相写坏共享 map。

## 路由

| 选项 | 说明 |
|---|---|
| `yu.WithTimeout(d)` | 路由级超时，超时返回 504 |
| `yu.WithBodyLimit(n)` | 请求体上限，超限返回 413（默认不限制） |
| `yu.WithInlineWaveLimit(n)` | 默认 1，按依赖就绪调度。设为 2 及以上时逐 wave 执行，含 ≤n 个技能的 wave 内顺序执行 |
| `yu.PartitionBy(keyFn, workers...)` | 分片串行调度，默认 32 条 lane |
| `yu.WithPartitionQueue(n, rejectFull)` | 每条 lane 默认缓冲 256 个任务。满时默认等待，开启拒绝后返回 503 |
| `yu.RequireAuth(fn)` | 读完正文后鉴权，成功后才执行业务技能 |
| `yu.RequireAuthBeforeBody(fn)` | 先鉴权，成功后才读取正文、选取分片并执行业务技能 |

静态路径优先于 `:param` 和 `*catch-all`，同一位置只允许一个通配符。路径存在但方法不匹配时返回 405 并携带 `Allow`，路径不存在时返回 404。

- 默认接受有、无尾斜杠两种写法。设置 `Config.RedirectTrailingSlash` 后，Yu 以 308 重定向到注册时的尾斜杠形式，保留查询字符串。
- HEAD 优先匹配显式注册的 HEAD，其次复用 GET。处理器收到的方法仍是 HEAD，响应只发状态和头部。`Allow` 会为 GET 列出 HEAD。
- 用 `r.RawMethod(http.MethodPost, "/callback", fn)` 或 `r.HandleMethod(method, pattern, handler)` 限定方法。`Raw` 和 `Handle` 继续注册全部七种内置方法。路径参数可通过 `req.PathValue(name)` 读取。

`Group("/api", nodes...)` 与 `Use(nodes...)` 中的节点不是中间件，它们和路由节点一起并入同一条类型驱动 DAG，顺序完全由类型决定。

## 登录回调与多值响应头

`Response.Header` 保留单值写法。用 `AddHeader` 或 `MultiHeader` 追加同名字段。每次调用 `SetCookie` 都会单独写入一条有效的 `Set-Cookie`，可以在同一次跳转中建立会话并清除临时 Cookie。

```go
resp := yu.Redirect(http.StatusSeeOther, "/account")
resp.SetCookie(&http.Cookie{Name: "session", Value: sessionID, Path: "/", Secure: true, HttpOnly: true})
resp.SetCookie(&http.Cookie{Name: "state", MaxAge: -1, Path: "/", Secure: true, HttpOnly: true})
return resp
```

## 编译期规则

以下情况会在启动期直接 panic，而不是在运行期给出错误答案：

- 路由没有任何技能产出 `yu.Response`
- 同一数据类型被多个技能生产
- 同一 wave 内多个技能产出 `yu.Response`
- `yu.Response` 出现在输入参数中
- `error` 不是最后一个返回值
- 使用变参函数
- 依赖不可解析或存在环
- 同一路径位置出现两个不同的通配符
- 路由 pattern 为空
- `Provide` 重复注册同一类型或传入 typed-nil

## 可观测性

```go
e.EnableDebugDAG("/debug/dag")
```

打开 `/debug/dag` 查看每条路由编译后的 wave 拓扑；`/debug/dag?format=json` 返回同样的结构化数据。调试路由自身不会出现在列表中。

## 项目结构

```
yu.go         Engine、Request、Response、HTTP 入口
dag.go        技能反射、拓扑编译、整层调度、panic/超时处理
ready.go      跨 wave 的依赖编译与就绪调度
auth.go       鉴权技能校验与身份检查
metrics.go    路由、节点和分片指标
lifecycle.go  停机与排空
http_error.go 带状态码的错误映射
router.go     trie 路由与路由条目
trie.go       路由树节点
group.go      路由分组
partition.go  分片调度器与路由选项
debug.go      拓扑可视化
docs/         文档：quickstart、advanced、API、benchmarks
examples/     可运行示例：quickstart、advanced、middleware、sse
benchmarks/   独立模块的框架对比基准
```

## 设计约束

- 技能必须是纯函数：不要修改 `Request`、单例或上游产出的共享对象。框架保证容器只读，但对象内部状态仍由你负责。
- 第一个非 nil 的 `error` 或非零 `Response` 会终止请求，取消其他在途技能。取消是协作式的，已开始的副作用不会回滚。若某个技能必须等鉴权通过，或返回响应前必须等写入完成，请显式消费对应技能的输出类型。
- 横切能力（CORS、压缩、访问日志）放在引擎外：`*Engine` 实现了 `http.Handler`，用标准 net/http 中间件包装即可。
- 技能 panic 会被恢复并记录到服务端日志；客户端只会收到 500，不暴露内部细节。
- 需要在「同一个值上做不同阶段的加工」时，请定义不同类型：

```go
type Price struct{ Cents int }
type DiscountedPrice Price

func FetchPrice(req yu.Request) Price
func ApplyDiscount(p Price) DiscountedPrice
func Checkout(p DiscountedPrice) yu.Response
```

## License

[MIT](LICENSE)
