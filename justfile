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

# 本机起服务，数据目录是 ./data；后面可以接 serve 的参数，如 just run --delay 150
run *args:
    cargo run --release --locked -- serve --data data {{args}}

# 体验码的命令，数据目录是 ./data，如 just code add --days 30 --alias 小明
code *args:
    cargo run --release --locked -- code --data data {{args}}

# 压测：场景是 idle（空着）、steady（平常）、flood（灌满），不给是三个都跑；别的参数看 just bench --help
bench *args:
    cargo build --release --locked
    cargo run --release --locked --quiet --example bench -- {{args}}
