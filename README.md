# Redis 与 Go 任务 API 源码对照

课程正文逐步实现的任务 API：MySQL 保存任务和完成事件，Redis 提供详情缓存、负缓存、固定窗口限流和租约操作。

## 环境与文件

- Go 1.25.7；依赖版本见 `go.mod` 和 `go.sum`。
- Redis 7.4.2，通过 `compose.redis.yaml` 启动，仅绑定本机 `16379`。
- 已完成 Gin/GORM 任务 API 课程的 MySQL 练习库；程序只接受回环地址。不要使用网站或其他业务数据库。
- `cmd/redis-probe/main.go`：第 2 篇完成后的类型实验。
- `cache.go`、`cache_test.go`：缓存旁路、负缓存、TTL 抖动与同键查询合并。
- `rate_limit.go`、`rate_limit_test.go`：Lua 原子计数与 HTTP 准入检查。
- `lease.go`、`lease_test.go`：随机 owner token、续期、释放及过期后的接手。
- `cache_failure_test.go`：缓存报错、连接无响应和连接池等待实验。
- `compose.redis-rdb.yaml`、`compose.redis-aof.yaml`：独立持久化实验，各自使用自己的卷与端口。

## 核对程序

在本目录执行：

```text
go mod verify
go test -count=1 ./...
go vet ./...
go build ./...
```

单元测试使用临时 SQLite 和内存缓存。没有设置集成环境变量时，Redis/MySQL 集成测试会显示 `SKIP`，表示未运行。

启动课程 Redis：

```text
docker compose -p mszlu-go-redis-lab -f compose.redis.yaml up -d --wait
```

PowerShell：

```powershell
$env:REDIS_ADDR = '127.0.0.1:16379'
go test -count=1 -v ./...
go run ./cmd/redis-probe
```

macOS/Linux Bash/Zsh：

```bash
export REDIS_ADDR='127.0.0.1:16379'
go test -count=1 -v ./...
go run ./cmd/redis-probe
```

启动 API 前，在同一终端保留自己的 `DB_ADDR`、`DB_NAME`、`DB_USER` 和 `DB_PASSWORD`，再运行 `go run .`。程序监听 `127.0.0.1:8080`，不要与已运行的 API 重复启动。

MySQL 集成测试通过 `MSZLU_MYSQL_TEST_ADDR`、`MSZLU_MYSQL_TEST_USER`、`MSZLU_MYSQL_TEST_PASSWORD` 和 `MSZLU_MYSQL_TEST_ALLOW_SCHEMA_CREATE=yes` 单独启用。地址必须为本机非默认端口，拒绝 3306/33060。测试创建随机 `go_task_api_test_*` 数据库，并在结束时删除自己创建的库；只使用专供课程的 MySQL 实例。

## 练习对照

- 并发回源：两项屏障测试的 `readers` 同时从 8 改为 16，应分别得到 16 次与 1 次查询。
- 负缓存：TTL 内增加一次相同 ID 的请求，查询计数仍为 1；到期后再查才增至 2。
- Lua 限流：并发 `requests=40, limit=5` 时有 40 个唯一计数，只有 5 个允许。路由测试 `limit=3, attempts=4` 时创建三行，第四次 429。
- 租约：A 的 TTL 为 500 毫秒、等待 600 毫秒后，B 可以接手，A 不能再续期或释放。
- 连接池：占住唯一连接并直接 GET。`PoolTimeout` 改为 80 毫秒或 120 毫秒，分别观察连接池错误的等待时长；归还连接后 Redis 返回 `redis.Nil`。

`-race` 需要当前 Go 支持的平台、CGO 和 C 编译器。配置完成后可运行 `go test -race -count=1 ./...`。带 `descriptionexercise` 构建标签的扩展测试沿用先修课程的可选题，需要先完成那道题的实现，不属于本课程默认测试集。

## 数据与使用说明

Redis 不是任务的唯一存储。缓存读写故障时详情回源；创建限流故障返回 503；完成事务提交后若删缓存失败，也返回 503，但 MySQL 已改变，应重试同一任务并核对事件数。

RDB/AOF 的正常重启实验不等同于断电测试，也不证明每条写入已落盘。持久化实验只操作本课程的 Compose 项目和卷。第三方组件与 Redis 的版本许可说明见 [DEPENDENCIES.md](DEPENDENCIES.md)。
