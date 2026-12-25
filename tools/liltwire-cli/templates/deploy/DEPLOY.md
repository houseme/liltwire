# 本机构建与部署

此示例仅用于本机验证。所有游戏连接和管理接口都绑定回环地址，不发布端口。monolith 使用单容器。split 和 all 使用同一网络命名空间里的 World 与 Gateway。每个实例各自持有内存中的一局，请保持单副本。修改 game.toml 端口时同步调整探针。

## TLS 挂载与探针

默认清单使用明文回环。按生成工程根目录的 `README.zh-CN.md` 为各进程设置证书配置路径，将 TOML 和 PEM 文件单独只读挂载至运行容器。只向 World 提供自己的服务端私钥，只向 Gateway 提供入口私钥和访问上游的客户端私钥。不要将证书目录加入构建上下文。配置 `LILTWIRE_ADMIN_TLS` 后，原 HTTP 探针会失败。改用容器内可读取运维证书的命令，证书服务名、端口和文件名需与当前实例一致。

```sh
curl --fail --silent --show-error --max-time 3 \
  --resolve admin.example.test:17001:127.0.0.1 \
  --cacert /run/tls/admin-ca.pem --cert /run/tls/operator.pem --key /run/tls/operator.key \
  https://admin.example.test:17001/readyz
```

## 构建

在生成的游戏项目根目录执行。将 LILTWIRE_ROOT 设置为包含 crates 和 tools 的框架仓库根目录。先运行测试生成 Cargo.lock。Docker 构建需要 BuildKit、支持 COPY --parents 的 [Dockerfile 1.20](https://docs.docker.com/reference/dockerfile/#copy---parents) 和公网依赖下载能力。

```sh
export LILTWIRE_ROOT=/path/to/liltwire
cargo test
FRAMEWORK_CONTEXT=$(mktemp -d)
(cd "$LILTWIRE_ROOT" && tar cf - Cargo.toml crates/*/Cargo.toml crates/*/build.rs crates/*/proto/*.proto \
  crates/*/src/*.rs crates/*/src/*/*.rs crates/liltwire-adapters/src/online/leases.lua \
  crates/*/examples/*.rs tools/*/Cargo.toml tools/*/src/*.rs) | tar xf - -C "$FRAMEWORK_CONTEXT"
docker buildx build --load --build-context liltwire="$FRAMEWORK_CONTEXT" -t liltwire-coop:local .
```

若游戏已通过 `Routes::tellus` 挂载原生 actor，先运行 `cargo +stable test --features tellus`，再为上面的构建命令追加 `--build-arg GAME_FEATURES=tellus`（放在最后的 `.` 前）。多个特性以逗号分隔。默认值为空。启动后检查 World 的 `/readyz` 以及 `liltwire_actor_ready`。模板自带的固定步长战斗继续使用 Room。

构建清单包含 Cargo 清单、Rust 源码、构建脚本、Protobuf 定义及编译时嵌入的 Redis 租约脚本。保留 `crates/*/src/*/*.rs`，否则会遗漏 World 的 actor、票据和网络同步模块。Cargo 解析依赖清单时还会查找显式声明的示例，因此构建阶段需要 `crates/*/examples/*.rs`。升级框架后重新生成构建上下文，并同步更新旧项目的 Dockerfile 和 Cargo.lock。liltwire-observability 需要 build.rs 读取 proto/runtime.proto，使用 protox 生成描述符。

构建器仅在容器中将本地依赖路径改为 /framework 下的路径。构建完成后可清理本次创建的临时目录。最终镜像只包含运行所需的系统文件、程序、game.toml 与 rules.toml。rules.toml 的顶层 revision 默认为 1，[values] 下 damage 默认为 1。修改镜像内的规则需重新构建部署。请保持开发凭据文件在 config/players.key，不要把凭据写入源码或配置。克隆项目后若缺少该文件，先运行 `liltwire dev-keys --dir .`。

## Docker Compose

用拥有开发凭据文件的普通用户执行。凭据文件只读挂载到 game 容器，客户端也在该容器内运行。

```sh
export LOCAL_UID="$(id -u)" LOCAL_GID="$(id -g)"
docker compose config --quiet
docker compose up -d --wait
docker compose exec -T game play 1
docker compose exec -T game play 2
docker compose down
```

## 本地 Kubernetes

确认当前上下文是自己的本地测试集群，先将本地镜像加载到每个可调度节点。模板使用 Never 拉取策略和 Pod 内部的 exec 探针，不创建 Service 或 Ingress。下面的命令创建独立测试命名空间并将开发凭据存成 Secret，仅在 game 容器中以只读卷挂载。不要在共享集群复用这些开发凭据。

```sh
kubectl config current-context
kubectl create namespace liltwire-demo
kubectl -n liltwire-demo create secret generic liltwire-players --from-file=players.key=config/players.key
kubectl -n liltwire-demo apply -f kubernetes.yaml
kubectl -n liltwire-demo rollout status deployment/liltwire-coop --timeout=90s
kubectl -n liltwire-demo exec deployment/liltwire-coop -c game -- play 1
kubectl -n liltwire-demo exec deployment/liltwire-coop -c game -- play 2
```

确认两名玩家的攻击依次使生命值降到 99 和 98。测试结束后移除这次部署和 Secret。

```sh
kubectl -n liltwire-demo delete -f kubernetes.yaml
kubectl -n liltwire-demo delete secret liltwire-players
```

## 模板验证记录与边界

以下为框架开发时使用默认玩法的验证记录。修改项目、规则或部署环境后需重新验证。

- 在 macOS arm64 的本机 OrbStack 上，使用 Docker Engine 29.8.2、Buildx 0.37.2、BuildKit 0.33.1 和 Compose 5.5.0，构建了 `init all` 的 Linux arm64 Release 镜像。构建阶段使用 Rust 1.100.1、Debian trixie 和 CMake，运行阶段使用 Debian trixie-slim 与 curl。初次构建依赖镜像仓库、Debian 软件源和 Cargo 依赖下载。
- 可观测性依赖加入后，重新生成了 init all 样例和 Cargo.lock，并使用包含 `crates/*/build.rs`、`crates/*/proto/*.proto` 的上下文重新构建。Release 构建日志确认编译 protox、liltwire-observability 和 liltwire-logging，未启用外部遥测或持续性能分析。
- 接入本地 actor 后，使用上面的筛选清单重新生成并构建了 `init all` 项目。Linux arm64 Release 构建包含 liltwire-actor。单体和分离部署都通过了就绪探测和双人游玩。默认玩法仍使用固定步长 Room。托管 actor 的故障与恢复由框架仓库的 `cargo +stable test --locked -p liltwire-app --test framework supervised_actor` 单独验证。
- 同一镜像分别启动了双容器 World/Gateway 和单容器 monolith。两种 Compose 文件都通过 config 校验。所有进程的就绪探针均返回 204。两轮独立游戏中玩家 1、2 先后命中，生命值均从 100 降到 99 再到 98。结束后已关闭测试容器。
- 构建时通过项目白名单和单独筛选的框架目录排除本地凭据、docs、.git 与 target。未挂载凭据时，运行镜像内确认不存在 /game/config/players.key 和 /game/src，默认 UID/GID 为 10001。启动后只有 game 容器挂载玩家文件，Gateway 内仍不存在该文件。此核验针对模板规定的路径，不会检查自行加入源码、配置或二进制常量的敏感内容。
- 两种 Kubernetes 清单已通过本机 YAML 解析与 `kubectl kustomize` 离线渲染，未连接真实集群，未验证准入策略、调度或 Secret 权限。未单独构建裁剪模式的镜像，未验证 Linux amd64、其他容器运行时、多机网络、高可用或生产容量。没有推送镜像。
