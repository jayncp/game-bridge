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

压测的数见下面的[性能](#性能)。

## 使用指南

部署的人：

1. 把服务跑起来（本机 `just run`，服务器见下一节），让玩家连得到它的端口（默认 46100，TCP）。
2. 给每个要玩的人（或者每一桌人）发一个体验码：`code add --days 30 --alias 小明`。打印出来的 `XXXX-XXXX-XXXX` 发给他。
   - 想限人数就加 `--max`：一个码同时能连几条。一个人一个码给 `--max 1`；一桌 8 个人共用一个码给 `--max 10`（留一两个余量）。
   - 快到期了：`code set 小明 --days 30`。不想让他用了：`code rm 小明`。
3. 告诉玩家服务器的地址和端口。

玩家（以魔法队列为例）：

1. 多人模式里填一次服务器的地址、端口、自己的体验码。
2. 房主创建房间，把"加入信息"（一行字，里面有 `gb://地址:端口/房间码`）发给朋友。
3. 朋友复制这一行，在加入房间里点粘贴。体验码不在里面，各用各的。

## 部署到服务器

服务器是 x86_64 的 Linux、用 systemd（Ubuntu、Debian、CentOS 这些都是）。下面的 `myserver` 换成你在 `~/.ssh/config` 里配好的别名；登录的用户要能 `sudo`（是 root 的话命令里的 `sudo` 留着也没关系）。这些步骤在一台干净的 Ubuntu 24.04 上照着做过。

### 第一次装

在本机的仓库目录里：

```sh
rustup target add x86_64-unknown-linux-musl   # 只要一次
just build-linux                              # 编出静态链接的包，不依赖服务器上的库
scp target/x86_64-unknown-linux-musl/release/game-bridge deploy/game-bridge.service myserver:/tmp/
ssh -t myserver '
  sudo install -m 755 /tmp/game-bridge /usr/local/bin/game-bridge &&
  sudo useradd --system --no-create-home --shell /usr/sbin/nologin game-bridge &&
  sudo install -m 644 /tmp/game-bridge.service /etc/systemd/system/game-bridge.service &&
  rm /tmp/game-bridge /tmp/game-bridge.service &&
  sudo systemctl daemon-reload &&
  sudo systemctl enable --now game-bridge &&
  sleep 1 && systemctl status game-bridge --no-pager --lines 5'
```

做完服务就在跑了：开机自己起，挂了自己重启。数据目录是 `/var/lib/game-bridge`（systemd 建的，只有 `game-bridge` 这个用户能读写）。

要改端口、各项限制，改 [deploy/game-bridge.service](deploy/game-bridge.service) 里 `ExecStart` 那一行再装（或者直接在服务器上改 `/etc/systemd/system/game-bridge.service`，然后 `sudo systemctl daemon-reload && sudo systemctl restart game-bridge`）。例子里总连接数限在 300，是按 3 Mbps 的固定带宽定的，带宽大就调大或者去掉。

### 开端口

入方向放开 **TCP 46100**，来源 `0.0.0.0/0`。例子里的服务只听 IPv4（`0.0.0.0:46100`）；要让 IPv6 的也能连，把服务文件里的 `--listen` 改成 `[::]:46100`（两种都收；macOS 上试过，Linux 默认也是），规则再加一条 `::/0`。玩家的地址不固定，谁能用靠体验码管。不用 UDP。

- 云厂商控制台里的安全组（或者防火墙）加这一条。
- 系统自己的防火墙开着的话也要放：`sudo ufw allow 46100/tcp`（Ubuntu），或者 `sudo firewall-cmd --permanent --add-port=46100/tcp && sudo firewall-cmd --reload`（CentOS）。

### 发码

```sh
just remote-code myserver add --days 30 --alias 小明
just remote-code myserver list
just remote-code myserver set 小明 --days 30
just remote-code myserver rm 小明
```

它在服务器上用 `game-bridge` 这个用户跑 `game-bridge code …`。直接登到服务器上做也一样：

```sh
sudo -u game-bridge env GAME_BRIDGE_DATA=/var/lib/game-bridge game-bridge code list
```

`code list` 的时间按服务器的时区。云服务器默认常常是 UTC，要看北京时间就设一次：`sudo timedatectl set-timezone Asia/Shanghai`。

### 升级、看日志

```sh
just deploy myserver                       # 编包、传上去、换掉、重启、看一眼起来没有
ssh myserver journalctl -u game-bridge -f  # 跟着看日志
ssh myserver systemctl status game-bridge  # 在不在跑、占多少内存
```

重启时房间都在内存里，正在打的局会断开；体验码在文件里，不受影响。魔法队列的房主有存档，重新建房间可以接着打。

### 卸掉

```sh
ssh -t myserver '
  sudo systemctl disable --now game-bridge &&
  sudo rm /etc/systemd/system/game-bridge.service /usr/local/bin/game-bridge &&
  sudo systemctl daemon-reload &&
  sudo userdel game-bridge'
# 体验码还留在 /var/lib/game-bridge，不要了再删：ssh -t myserver sudo rm -r /var/lib/game-bridge
```

## 开发

`just check` 静态检查，`just test` 测试。约定见 [AGENTS.md](AGENTS.md)。

## 性能

`just bench` 量的：macOS、Linux 两列 2026-12-30，云服务器一列 2026-12-31。服务限成 2 个工作线程，压测和它在同一台机器上，走回环。

| 场景 | 目标 | macOS | Linux | 云服务器 |
|---|---|---|---|---|
| 空着：2000 条连接都进了房间，25 秒什么都不发 | 内存不到 200 MB | 34.5 MB | 35.5 MB | 35.6 MB |
| 平常：250 个房间、每个 8 个人，每人每秒 5 条 200 字节的（一共每秒 1 万条），30 秒 | CPU 不到一个核的 20% | 12.2% | 24.7% | 23.9% |
| 　　服务里多出来的延迟，50% / 99% | 99% 不到 1 毫秒 | 0.014 / 0.033 毫秒 | 0.093 / 1.156 毫秒 | 0.027 / 0.176 毫秒 |
| 　　经过服务的延迟，最大 | | 13.6 毫秒 | 8.8 毫秒 | 17.5 毫秒 |
| 　　内存 | | 35.0 MB | 36.0 MB | 36.0 MB |
| 灌满：一个房间，房主和 7 个成员尽量快地互发 32 字节的，10 秒 | 每秒 10 万条以上 | 1257 万条 | 578 万条 | 90 万条 |

- 机器：Apple M4 Pro（12 核，24 GB），macOS 26.0.1，开着别的程序；Linux 是同一台机器上 OrbStack 的虚拟机（arm64，静态的 musl 包）；云服务器是 2 核 2 GB 的 x86_64（静态的 musl 包，`351b7e8`），上面还跑着别的服务，压测的进程调低了优先级、和服务抢同一个核，所以灌满的数小得多，不是服务的上限。
- Linux 上平常的两项差一点没到，主要是多走一跳本身的开销：同样 2 个线程、只搬字节的转发进程（对照），CPU 就要 16.9%，99% 的延迟就多 1.030 毫秒。服务比它多 8% 的 CPU、0.13 毫秒。云服务器上延迟到了，CPU 差 3.9%，同样的原因：对照要 16.3%。
- 灌满时一次读写带很多条，摊下来一条只要 0.1–0.2 微秒；平常时每条各要一次读、一次写、一次唤醒，花的大头在系统调用上。

怎么量的（[examples/bench.rs](examples/bench.rs)）：

- CPU、内存只量服务那个进程：Linux 读 `/proc`，macOS 用 `ps`。内存是常驻的，不含内核里 socket 的缓冲区。
- 每条消息带着发出的时间、哪一路、第几条，后面的内容由它们算出来，收到时逐个字节核对；少了、重了、乱了、连接断了都算失败。
- "多出来的"是减掉直接连的：同样多的房主和成员、同样的节奏，不经过服务再量一遍。最大的一项不减，两遍的最大都是系统偶尔整个卡 5–20 毫秒造成的。同样的原因，99% 是每一秒各算一个再取中位数；整段的压测也会打印（macOS 0.075 毫秒，Linux 1.659 毫秒，都没减直接连的）。
- 压测自己不是瓶颈：平常时它的 CPU 是一个核的 25%–35%。灌满时服务在 macOS 上用满了 2 个线程；在 Linux 上只用了 60%，多半是压测这一头先到顶了，不是服务的上限。

小带宽的机器上，先到头的是带宽：3 Mbps 一秒只有约 375 KB，上面"平常"的量光内容就要每秒 2 MB，这时 CPU 还闲着。所以部署时按带宽限总连接数（`--max-conns`）。

自己跑：`just bench` 三个场景都跑，约 2 分钟；`just bench steady` 只跑一个（`idle`、`steady`、`flood`）；`just bench steady -- --delay 5` 后面接 `serve` 的参数。要同时打开约 3600 个文件，不够时它会说怎么调。

## 协议

代码 [AGPL-3.0-or-later](LICENSE)。
