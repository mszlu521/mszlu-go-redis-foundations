# 第三方组件

本仓库提供课程程序及依赖清单，不包含 Redis/MySQL 镜像、Go 工具链或第三方库源码。依赖安装与镜像获取由使用者的 Go/Docker 工具完成。具体版本和校验值以 `go.mod`、`go.sum` 为准；各组件保留原作者版权与许可。

| 组件 | 本课程版本 | 用途 | 许可来源 |
| --- | --- | --- | --- |
| Go | 1.25.7 | 编译与标准库 | [Go LICENSE](https://go.dev/LICENSE) |
| Gin | v1.10.1 | HTTP 路由 | [MIT](https://github.com/gin-gonic/gin/blob/v1.10.1/LICENSE) |
| GORM | v1.25.12 | 数据访问 | [MIT](https://github.com/go-gorm/gorm/blob/v1.25.12/License) |
| GORM MySQL driver | v1.5.7 | MySQL 方言 | [MIT](https://github.com/go-gorm/mysql/blob/v1.5.7/License) |
| go-sql-driver/mysql | v1.7.0 | MySQL 连接 | [MPL 2.0](https://github.com/go-sql-driver/mysql/blob/v1.7.0/LICENSE) |
| go-redis/v9 | v9.22.0 | Redis 客户端 | [BSD 2-Clause](https://github.com/redis/go-redis/blob/v9.22.0/LICENSE) |
| golang.org/x/sync | v0.10.0 | singleflight | [BSD 3-Clause](https://cs.opensource.google/go/x/sync/+/refs/tags/v0.10.0:LICENSE) |
| glebarez/sqlite | v1.11.0 | 测试用 SQLite 驱动 | [MIT](https://github.com/glebarez/sqlite/blob/v1.11.0/LICENSE) |
| Redis 服务端 | 7.4.2 | 本地缓存、计数和租约 | [Redis 7.4.2 许可](https://github.com/redis/redis/blob/7.4.2/LICENSE.txt) |
| MySQL 服务端 | 8.0 系列 | 课程独立数据库 | [MySQL 许可说明](https://www.mysql.com/about/legal/licensing/) |

Redis 7.4 使用 RSALv2/SSPLv1 双重许可，不能套用早期 Redis 的 BSD 许可说明；Redis 服务端许可也不等于 Go 客户端许可。课程只在本地使用 Redis 做实验，不授予向外提供 Redis 托管服务的权利。

间接依赖及其精确版本可用 `go list -m all` 查看，许可原文保存在各模块下载目录。通过 `go env GOMODCACHE` 查看本机目录。重新分发第三方源码、可执行文件或容器时，应保留相应版权和许可文件，并按实际分发形式核对义务。
