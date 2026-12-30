# game-bridge

一个轻量的游戏中转服务：不在同一个网里的玩家都连到它，它按房间把消息原样转过去。它不算任何游戏的规则，也不看消息里是什么，所以哪个游戏都能用。

- 走 WebSocket，一个端口（默认 46100），明文。
- 一个可执行文件、一个数据目录；用体验码管谁能用。
- 第一个用它的是[魔法队列](https://github.com/jayncp/autochess-v1)的多人模式。

游戏怎么接：[docs/protocol.md](docs/protocol.md)。

## 本机怎么跑

要有 [Rust](https://rustup.rs) 和 [just](https://just.systems)。

```text
just run                                # 起服务，数据目录是 ./data
just run --delay 150                    # 调试：每一帧晚 150 毫秒转发
just code add --days 30 --alias 小明      # 另开一个终端发一个码
```

也可以编出来直接用：`cargo build --release`，可执行文件是 `target/release/game-bridge`。

## 命令

```text
game-bridge serve                          起服务
game-bridge code add --days 30 --alias 小明  生成一个 30 天到期的体验码，打印出来；别名可以不给，不能重复
game-bridge code add --days 7 --max 8      这个码同时最多 8 条连接；不给 --max 是不限
game-bridge code set 小明 --days 30          改成从现在起 30 天到期，过期的码这样重新能用
game-bridge code set 小明 --max 4 --alias 小明一家  改同时几条（0 是不限）、别名；几项可以一起改
game-bridge code list                      列出所有的码，时间是本机的时区
game-bridge code rm 小明                    删掉，给码或者别名都行；正连着的马上断开
```

- 数据目录用 `--data 目录` 或者环境变量 `GAME_BRIDGE_DATA` 给，默认是当前目录下的 `data`。`serve` 和 `code` 要用同一个。
- 发码、改码、删码不用重启，服务 2 秒内自己重读。`code` 要用跑服务的那个用户来跑，不然服务读不了改过的文件（日志里会说，照旧用手里的）。
- 到期、把 `--max` 调小都只挡新的连接，正连着的不断；`rm` 是马上断开。
- 日志写在标准错误里，只写别名或者码的前 4 位。

`serve` 的各项限制都能用参数改，看 `game-bridge serve --help`；默认的数见[协议第 7 节](docs/protocol.md#7-心跳和限制)。

部署到服务器的步骤、压测的数：还没有（[计划](docs/plans/relay-v1.md)第 2 期）。

## 开发

`just check` 静态检查，`just test` 测试。约定见 [AGENTS.md](AGENTS.md)。

## 协议

代码 [AGPL-3.0-or-later](LICENSE)。
