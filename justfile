# 列出命令
default:
    @just --list

# 静态检查：格式、clippy（警告当错误）
check:
    cargo fmt --check
    cargo clippy --all-targets --locked -- -D warnings

# 测试：起真的服务，用 WebSocket 客户端连
test *args:
    cargo test --locked {{args}}

# 压测：场景是 idle（空着）、steady（平常）、flood（灌满），不给是三个都跑；别的参数看 just bench --help
bench *args:
    cargo build --release --locked
    cargo run --release --locked --quiet --example bench -- {{args}}

# 本机起服务，数据目录是 ./data；后面可以接 serve 的参数，如 just run --delay 150
run *args:
    cargo run --release --locked -- serve --data data {{args}}

# 体验码的命令，数据目录是 ./data，如 just code add --days 30 --alias 小明
code *args:
    cargo run --release --locked -- code --data data {{args}}

# 给服务器的包：x86_64 的 Linux，静态链接，不依赖服务器上的库。第一次要装目标：rustup target add x86_64-unknown-linux-musl
build-linux:
    CARGO_TARGET_X86_64_UNKNOWN_LINUX_MUSL_LINKER=rust-lld cargo build --release --locked --target x86_64-unknown-linux-musl
    @ls -lh target/x86_64-unknown-linux-musl/release/game-bridge

# 升级服务器上的（第一次装照 README 的"部署到服务器"）：编包、传上去、换掉、重启、看一眼起来没有。host 是 ~/.ssh/config 里的别名
deploy host: build-linux
    scp target/x86_64-unknown-linux-musl/release/game-bridge {{host}}:/tmp/game-bridge
    ssh -t {{host}} 'sudo install -m 755 /tmp/game-bridge /usr/local/bin/game-bridge && rm /tmp/game-bridge && sudo systemctl restart game-bridge && sleep 1 && systemctl status game-bridge --no-pager --lines 5'

# 服务器上的体验码，如 just remote-code 我的服务器 add --days 30 --alias 小明
remote-code host *args:
    ssh -t {{host}} sudo -u game-bridge env GAME_BRIDGE_DATA=/var/lib/game-bridge game-bridge code {{args}}
