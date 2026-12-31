# AGENTS.md

game-bridge：按房间透传的游戏中转服务，Rust，一个可执行文件。第一个用它的是魔法队列（`jayncp/autochess-v1`）的多人模式。与用户用中文交流。

## 现状

计划 `docs/plans/relay-v1.md`，分四期。第 1 期（服务本身）、第 2 期（压测、给服务器的包、部署的命令和文档；部署的步骤在一台干净的 Ubuntu 24.04 上照着做过，压测的数在 README 的"性能"）做完了；游戏那边的第 3 期（`autochess-v1` 的 `docs/plans/relay.md`）、部署和真机试的第 4 期也做完了（2026-12-31），云服务器上的压测同样在“性能”里。

## 目录

- `src/`
  - `main.rs`：命令行，`serve` 的参数（`Config`）
  - `server.rs`：监听、握手、一条连接从头到尾（读的任务）
  - `link.rs`：一条连接写的那一头：队列、写的任务、怎么关、关闭码
  - `room.rs`：房间的总表、成员表（`Session`、转发用的快照 `Roster`）、房主断了再回来
  - `codes.rs`：体验码的文件和命令、服务手里的那一份
  - `limits.rs`：连接数、试错的次数、流量（`Meter`）
- `examples/bench.rs`：压测，假的房主和成员、不经过服务的基线、只搬字节的对照；不进发布的包
- `tests/service.rs`：集成测试，起真的服务，用 WebSocket 客户端连
- `deploy/game-bridge.service`：systemd 的服务（用户 `game-bridge`，数据目录 `/var/lib/game-bridge`）
- `docs/protocol.md`：协议，别的游戏照着接；`docs/plans/`：计划

## 命令

- `just check`：`cargo fmt --check`、`cargo clippy`（警告当错误）
- `just test`：测试，几秒；只跑一条 `just test 踢人`
- `just bench [idle|steady|flood]`：压测，不给场景是三个都跑，约 2 分钟；不进 `just test`。改了转发的路就跑，数写在 README 的"性能"。跑的时候别同时干别的重活
- `just run [serve 的参数]`：本机起服务，数据目录 `./data`；`just code <add|set|list|rm> …`：同一个目录的体验码
- `just build-linux`：给服务器的包（`x86_64-unknown-linux-musl`，静态链接；在 macOS 上用 Rust 自带的 `rust-lld` 链接，不用另装工具，所以依赖里不能有要 C 编译器的）
- `just deploy <ssh 别名>`：升级服务器上的（编包、传、换、重启）；`just remote-code <ssh 别名> <add|set|list|rm> …`：服务器上的体验码。第一次装照 README

## 做法上要守住的

- 协议是和游戏的约定：改之前先问用户。改了 `docs/protocol.md` 跟着改；不兼容的改动给 `server.rs` 的 `VERSION` 加一。
- 转发的那条路（`Server::relay` → `Link::send` → `Writer::frames`）：不拷贝内容、不碰 JSON、不写日志、不拿全局的锁。总表的锁只在连上、断开时用；房主的成员表用快照，`version` 变了才换。
- 读用 `tokio-tungstenite`，写是自己的：库写的时候会把内容拷进它的缓冲区。所以库顺手写的（pong、回关闭）在 `Meter` 里丢掉，由 `link.rs` 写。
- 顺序：一个成员的数据和 `leave` 都由他自己的任务放进房主的队列，也只有它把自己从成员表里拿掉（先放 `leave` 再出表）；带着 `old` 重连的等老的那条办完这些（`Link::replace`）再加入；答复、进成员表、`join` 在总表的锁里按这个先后做。
- 关一条连接有两种：`Link::close` 是队列里的发完、等 `--linger-ms`、再关（Godot 一收到关闭，没读的就取不出来了）；`Link::abort` 是马上关。
- 体验码的文件重读时（`CodeBook::replace`），码还在的连接原样留下，只有码没了的才断开。
- 时区（`jiff`）只在 `code` 的命令里用。它自己读 `TZ`、`/etc/localtime`，不靠 C 库，静态的 musl 包里也对。
- 日志里不写完整的体验码，用 `Code::label`。

## 约定

- 文档、注释、提交信息用中文，提交信息不加 AI 署名。
- 依赖尽量少。库的写法先查当前的文档。
- 计划放 `docs/plans/`；阶段性的任务在分支上做，用户审过再合并。
- 不做的（计划第 1 节）：账号、匹配、房间列表、存档、网页后台、TLS、UDP。
