//! game-bridge：按房间透传的游戏中转服务。命令行在这里；协议见 docs/protocol.md。

mod codes;
mod limits;
mod link;
mod room;
mod server;

use std::error::Error;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::process::ExitCode;
use std::time::Duration;

use clap::{Args, Parser, Subcommand};

type Outcome = Result<(), Box<dyn Error>>;

#[derive(Parser)]
#[command(name = "game-bridge", version, about = "按房间透传的游戏中转服务")]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// 起服务
    Serve(Config),
    /// 管体验码：直接改数据目录里的文件，正在跑的服务几秒内自己重读
    Code {
        #[command(flatten)]
        data: DataDir,
        #[command(subcommand)]
        action: CodeAction,
    },
}

#[derive(Args)]
struct DataDir {
    /// 数据目录（里面是 codes.json）
    #[arg(
        long = "data",
        env = "GAME_BRIDGE_DATA",
        default_value = "data",
        global = true
    )]
    dir: PathBuf,
}

#[derive(Subcommand)]
enum CodeAction {
    /// 生成一个体验码，打印出来
    Add {
        /// 几天后到期
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..=36500))]
        days: u32,
        /// 别名，不能重复；日志里写它
        #[arg(long)]
        alias: Option<String>,
        /// 同时最多几条连接，不给是不限
        #[arg(long, value_parser = clap::value_parser!(u32).range(1..))]
        max: Option<u32>,
    },
    /// 改一个码，至少给一项；正连着的不会断开
    Set {
        /// 码或者别名
        code: String,
        #[command(flatten)]
        change: Change,
    },
    /// 列出所有的码
    List,
    /// 删掉一个码，正连着的马上断开
    Rm {
        /// 码或者别名
        code: String,
    },
}

#[derive(Args)]
#[group(required = true, multiple = true)]
struct Change {
    /// 改成从现在起几天后到期；过期的码这样重新能用
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..=36500))]
    days: Option<u32>,
    /// 改成同时最多几条连接，0 是不限
    #[arg(long)]
    max: Option<u32>,
    /// 改成新的别名，不能和别的重复
    #[arg(long)]
    alias: Option<String>,
}

/// serve 的参数。时间都是秒，可以写小数
#[derive(Args)]
pub struct Config {
    #[command(flatten)]
    data: DataDir,
    /// 用几个工作线程，不给是有几个核用几个
    #[arg(long, value_parser = clap::value_parser!(u16).range(1..=1024))]
    threads: Option<u16>,
    /// 听哪个地址
    #[arg(long, default_value = "0.0.0.0:46100")]
    listen: SocketAddr,
    /// 一共最多多少条连接
    #[arg(long, default_value_t = 2000, value_parser = at_least_one)]
    max_conns: usize,
    /// 一个地址最多多少条连接
    #[arg(long, default_value_t = 32, value_parser = at_least_one)]
    max_per_ip: usize,
    /// 一个房间最多几个成员（不算房主）
    #[arg(long, default_value_t = 32, value_parser = clap::value_parser!(u16).range(1..))]
    max_members: u16,
    /// 一帧最大多少 KB
    #[arg(long, default_value_t = 256, value_parser = at_least_one)]
    max_frame_kb: usize,
    /// 一条连接发过来的流量，平均每秒多少 KB
    #[arg(long, default_value_t = 256, value_parser = at_least_one)]
    rate_kb: usize,
    /// 流量可以攒多少 KB
    #[arg(long, default_value_t = 2048, value_parser = at_least_one)]
    burst_kb: usize,
    /// 等着发给一条连接的最多攒多少 KB，满了（对面收得太慢）就断开它
    #[arg(long, default_value_t = 1536, value_parser = at_least_one)]
    queue_kb: usize,
    /// 连上多久没握完手就断开
    #[arg(long, default_value = "5", value_parser = seconds)]
    handshake_secs: Duration,
    /// 隔多久发一个 ping
    #[arg(long, default_value = "5", value_parser = seconds)]
    ping_secs: Duration,
    /// 多久没有任何回音就断开
    #[arg(long, default_value = "20", value_parser = seconds)]
    dead_secs: Duration,
    /// 一个地址在一段时间里握手最多失败几次（码不对、房间码不对）
    #[arg(long, default_value_t = 10, value_parser = at_least_one)]
    fail_max: usize,
    /// 上面说的一段时间是多久
    #[arg(long, default_value = "60", value_parser = seconds)]
    fail_window_secs: Duration,
    /// 失败太多次之后，多久里都答 busy
    #[arg(long, default_value = "300", value_parser = seconds)]
    fail_block_secs: Duration,
    /// 房主断了，房间码留多久
    #[arg(long, default_value = "60", value_parser = seconds)]
    hold_secs: Duration,
    /// 隔多久看一次体验码的文件变没变
    #[arg(long, default_value = "2", value_parser = seconds)]
    reload_secs: Duration,
    /// 最后一帧发出去之后，等多少毫秒再关连接（有的客户端一收到关闭，还没读的就取不出来了）
    #[arg(long, default_value_t = 500, value_parser = clap::value_parser!(u64).range(..=5000))]
    linger_ms: u64,
    /// 调试用：每一帧转发前等多少毫秒
    #[arg(long, default_value_t = 0, value_parser = clap::value_parser!(u64).range(..=10000))]
    delay: u64,
}

impl Config {
    /// 几个数之间对不上的
    fn check(&self) -> Result<(), &'static str> {
        if self.burst_kb < self.max_frame_kb {
            return Err("--burst-kb 不能小于 --max-frame-kb");
        }
        if self.queue_kb <= self.max_frame_kb {
            return Err("--queue-kb 要大于 --max-frame-kb");
        }
        if self.dead_secs <= self.ping_secs {
            return Err("--dead-secs 要大于 --ping-secs");
        }
        Ok(())
    }
}

fn at_least_one(text: &str) -> Result<usize, String> {
    // 上限只是防止换算成字节时溢出
    match text.parse() {
        Ok(n @ 1..=1_000_000_000) => Ok(n),
        _ => Err("要是 1 到 1000000000 的整数".into()),
    }
}

fn seconds(text: &str) -> Result<Duration, String> {
    match text.parse::<f64>() {
        Ok(n) if (0.001..=1e8).contains(&n) => Ok(Duration::from_secs_f64(n)),
        _ => Err("要是大于 0 的秒数".into()),
    }
}

fn main() -> ExitCode {
    let done = match Cli::parse().command {
        Command::Serve(config) => serve(config),
        Command::Code { data, action } => code(&data, action),
    };
    match done {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("出错了：{error}");
            ExitCode::FAILURE
        }
    }
}

fn serve(config: Config) -> Outcome {
    config.check()?;
    let mut runtime = tokio::runtime::Builder::new_multi_thread();
    if let Some(threads) = config.threads {
        runtime.worker_threads(threads.into());
    }
    runtime.enable_all().build()?.block_on(server::run(config))
}

fn code(data: &DataDir, action: CodeAction) -> Outcome {
    match action {
        CodeAction::Add { days, alias, max } => {
            let code = codes::add(&data.dir, days, alias, max)?;
            println!("{}", code.code);
        }
        CodeAction::Set { code, change } => {
            let Change { days, max, alias } = change;
            print!("{}", codes::set(&data.dir, &code, days, max, alias)?);
        }
        CodeAction::List => print!("{}", codes::list(&data.dir)?),
        CodeAction::Rm { code } => {
            let gone = codes::remove(&data.dir, &code)?;
            println!("删掉了 {}", gone.label());
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 默认的数() {
        let Command::Serve(config) = Cli::parse_from(["game-bridge", "serve"]).command else {
            panic!("不是 serve");
        };
        config.check().unwrap();
        assert_eq!(config.ping_secs, Duration::from_secs(5));
        assert_eq!(config.dead_secs, Duration::from_secs(20));
        assert_eq!(config.queue_kb, 1536);
        assert_eq!(config.threads, None);
    }
}
