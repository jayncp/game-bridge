//! 压测：起一个发布版的服务，再起很多假的房主和成员连上去，量计划 3.6 的三个场景。用 `just bench` 跑。
//!
//! - 服务是单独的一个进程，CPU、内存都只量它的；假的房主和成员在这个进程里，分在两个各自的运行时，
//!   房主和成员之间只有 socket，和两个进程一样，但用的是同一只单调的钟，不用对表。
//! - 每条消息带着发出的时间、哪一路、第几条，后面填满由这两个数算出来的内容；收到时逐个字节核对，漏、重、乱都算失败。
//! - 延迟另量一遍不经过服务的：同样多的房主和成员、同样的节奏，成员和房主直接连。两遍的差是服务里多出来的
//!   （含多走的一次回环）；经过服务的那一遍本身就是它的上限。
//! - 再加一个对照：直接连的中间插一个只搬字节的转发进程，线程数和服务一样。它的 CPU 和延迟是"多走一跳"本身的底，
//!   服务比它多的才是服务自己的代码花的。
//! - 桌面的系统会隔一阵整个卡 10–25 毫秒（直接连的那一遍也有），一卡就盖过整段的 99%。所以另按每一秒各算一个 99%，
//!   取它们的中位数来比；整段的数照样打印。

use std::collections::BTreeMap;
use std::error::Error;
use std::fs;
use std::io::{BufRead, BufReader};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, ExitCode, Stdio};
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use clap::{Parser, ValueEnum};
use futures_util::{FutureExt, SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::{TcpListener, TcpStream};
use tokio::runtime::{Builder, Handle, Runtime};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::protocol::WebSocketConfig;
use tokio_tungstenite::{WebSocketStream, accept_async_with_config, client_async_with_config};

type Outcome<T> = Result<T, Box<dyn Error + Send + Sync>>;
type Socket = WebSocketStream<TcpStream>;

/// 空着、平常：多少个房间、一个房间几个成员（不算房主）
const ROOMS: usize = 250;
const MEMBERS: usize = 7;
/// 平常：每人每秒几条、隔多久一条、一条多大
const PER_SECOND: u32 = 5;
const EVERY: Duration = Duration::from_millis(1000 / PER_SECOND as u64);
const SIZE: usize = 200;
/// 都连上之后过多久开始发
const SOON: Duration = Duration::from_secs(2);
/// 灌满：一条多大、每一路最多有几条在路上（再多服务那头的队列会满，要断开）
const SMALL: usize = 32;
const WINDOW: u32 = 1024;
/// 消息的开头：时间 8 字节、哪一路 4 字节、第几条 4 字节
const HEAD: usize = 16;
/// 一次同时连多少条（macOS 等着接的连接最多排 128 条）
const AT_ONCE: usize = 50;
/// 假的房主、假的成员各用几个线程。多了互相抢着醒，延迟的尾巴反而长
const CREW: usize = 2;
/// 发完之后等收齐、连上之后等答复，最多这么久
const PATIENCE: Duration = Duration::from_secs(10);

#[derive(Parser)]
#[command(about = "压测：起一个发布版的服务，量内存、CPU、延迟、每秒转发多少条")]
struct Options {
    /// 哪个场景，不给是三个都跑
    #[arg(value_enum)]
    scene: Option<Scene>,
    /// 服务用几个工作线程
    #[arg(long, default_value_t = 2)]
    threads: usize,
    /// 量多少秒，不给是空着 25、平常 30、灌满 10
    #[arg(long, value_parser = clap::value_parser!(u32).range(1..=600))]
    seconds: Option<u32>,
    /// 对照用的转发进程：来一条连接，就连一条到这个地址，两头搬字节。压测自己起它
    #[arg(long, hide = true)]
    forward: Option<SocketAddr>,
    /// 接在后面给 serve 的参数，如 -- --delay 5
    #[arg(last = true)]
    serve: Vec<String>,
}

#[derive(Clone, Copy, ValueEnum)]
enum Scene {
    /// 空着：2000 条连接都进了房间，什么都不发
    Idle,
    /// 平常：250 个房间、每个 8 个人，每人每秒 5 条 200 字节的
    Steady,
    /// 灌满：一个房间，房主和 7 个成员尽量快地互发 32 字节的
    Flood,
}

fn main() -> ExitCode {
    let options = Options::parse();
    let done = match options.forward {
        Some(to) => forward(to, options.threads),
        None => run(&options),
    };
    match done {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("压测失败：{error}");
            ExitCode::FAILURE
        }
    }
}

fn run(options: &Options) -> Outcome<()> {
    let scenes = match options.scene {
        Some(scene) => vec![scene],
        None => vec![Scene::Idle, Scene::Steady, Scene::Flood],
    };
    enough_files(&scenes)?;
    let cores = std::thread::available_parallelism()?;
    let (os, arch) = (std::env::consts::OS, std::env::consts::ARCH);
    println!(
        "{os} {arch}，{cores} 核；服务 {} 个工作线程",
        options.threads
    );
    let crew = Crew {
        hosts: Builder::new_multi_thread()
            .worker_threads(CREW)
            .enable_all()
            .build()?,
        members: Builder::new_multi_thread()
            .worker_threads(CREW)
            .enable_all()
            .build()?,
    };
    for scene in scenes {
        println!();
        crew.members.block_on(async {
            match scene {
                Scene::Idle => idle(options, &crew).await,
                Scene::Steady => steady(options, &crew).await,
                Scene::Flood => flood(options, &crew).await,
            }
        })?;
    }
    Ok(())
}

/// 对照用的转发进程，一直跑到被停掉
fn forward(to: SocketAddr, threads: usize) -> Outcome<()> {
    let mut runtime = Builder::new_multi_thread();
    let runtime = runtime.worker_threads(threads).enable_all().build()?;
    runtime.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        println!("在听 {}", listener.local_addr()?);
        loop {
            let (mut near, _) = listener.accept().await?;
            near.set_nodelay(true)?;
            tokio::spawn(async move {
                let mut far = connect(to).await?;
                tokio::io::copy_bidirectional(&mut near, &mut far).await
            });
        }
    })
}

/// 打开文件数的上限够不够；服务、对照是这个进程起的，上限一样
fn enough_files(scenes: &[Scene]) -> Outcome<()> {
    let need = |scene: &Scene| match scene {
        Scene::Idle => ROOMS * (MEMBERS + 1),
        // 直接连的那一遍，两头都在这个进程里
        Scene::Steady => 2 * ROOMS * MEMBERS,
        Scene::Flood => MEMBERS + 1,
    };
    let need = scenes.iter().map(need).max().unwrap_or(0) + 100;
    let out = Command::new("sh").args(["-c", "ulimit -n"]).output()?;
    let text = String::from_utf8_lossy(&out.stdout).trim().to_string();
    // unlimited 认不成数，就是够
    if text.parse::<usize>().is_ok_and(|limit| limit < need) {
        return Err(format!(
            "打开文件数的上限是 {text}，要 {need}。在同一个终端里先跑 ulimit -n {}，再跑一遍；\
             它说不行时是硬上限（ulimit -Hn）也不够，Linux 上改 /etc/security/limits.conf 的 nofile 再重新登录",
            need.next_multiple_of(1024)
        )
        .into());
    }
    Ok(())
}

// ---------- 三个场景 ----------

async fn idle(options: &Options, crew: &Crew) -> Outcome<()> {
    let seconds = options.seconds.unwrap_or(25);
    println!(
        "空着：{} 条连接，{seconds} 秒什么都不发",
        ROOMS * (MEMBERS + 1)
    );
    let service = Service::start(options, &[])?;
    let before = service.usage()?;
    let (hosts, members) = crew.through(&service, ROOMS, 8 * 1024).await?;
    let board = Board::new(ROOMS * MEMBERS, hosts.len() + members.len());
    // 空着的时候也要有人回 ping。量完内存，每一路各发一条，看是不是都还通。
    // 晚 1 秒再发：最后一次量的时候不能已经有消息在走
    let quiet = Duration::from_secs(seconds.into());
    let start = Instant::now() + quiet + Duration::from_secs(1);
    let every = Duration::from_millis(100);
    let pace = |end: &End| (Duration::ZERO, end.lanes.len() as u32, every);
    let work = crew.paced(&board, hosts, members, start, pace);
    let first = service.usage()?;
    let peak = service.watch(quiet, &board).await?;
    let last = service.usage()?;
    work.finish(&board, 2 * (ROOMS * MEMBERS) as u64).await?;
    service.alive()?;

    let each = (last.memory - before.memory) / (ROOMS * (MEMBERS + 1)) as f64;
    println!(
        "  服务的内存 {:.1} MB（最高 {:.1}，没有连接时 {:.1}；一条连接 {:.1} KB）{}",
        last.memory / MB,
        peak / MB,
        before.memory / MB,
        each / 1024.0,
        verdict("不到 200 MB", peak < 200.0 * MB)
    );
    println!(
        "  服务的 CPU {:.1}%（只有心跳）",
        last.percent(&first, quiet)
    );
    println!(
        "  之后每一路各发一条，{} 条都收到、内容对",
        board.received()
    );
    Ok(())
}

async fn steady(options: &Options, crew: &Crew) -> Outcome<()> {
    let seconds = options.seconds.unwrap_or(30);
    let people = ROOMS * (MEMBERS + 1);
    let each = seconds * PER_SECOND;
    let total = people as u64 * u64::from(each);
    println!(
        "平常：{ROOMS} 个房间、每个 {} 个人，每人每秒 {PER_SECOND} 条 {SIZE} 字节的，{seconds} 秒",
        MEMBERS + 1
    );
    let length = Duration::from_secs(seconds.into());

    // 不经过服务的两遍，各跑一半的时间
    let half = (seconds / 2).max(1);
    let (direct, direct_cpu) = baseline(options, crew, half, false).await?;
    let (control, control_cpu) = baseline(options, crew, half, true).await?;

    let service = Service::start(options, &[])?;
    let (hosts, members) = crew.through(&service, ROOMS, 8 * 1024).await?;
    let board = Board::new(ROOMS * MEMBERS, hosts.len() + members.len());
    let start = Instant::now() + SOON;
    let pace = |end: &End| (phase(end.number), each, EVERY);
    let work = crew.paced(&board, hosts, members, start, pace);
    sleep_until(start).await;
    let (before, mine) = (service.usage()?, Usage::of(std::process::id())?);
    let peak = service.watch(length, &board).await?;
    let cpu = service.usage()?.percent(&before, length);
    let client = Usage::of(std::process::id())?.percent(&mine, length);
    let relayed = Latency::new(work.finish(&board, total).await?);
    service.alive()?;

    println!("  转发 {total} 条，都收到、没乱");
    println!("  延迟（毫秒）      50%     99%   99.9%    最大   每秒 99% 的中位数");
    relayed.print("经过服务");
    control.print("对照    ");
    direct.print("直接连  ");
    println!(
        "  服务里多出来的（减直接连）：50% {:.3}、每秒 99% 的中位数 {:.3} 毫秒{}",
        relayed.at(0.5) - direct.at(0.5),
        relayed.typical - direct.typical,
        verdict("99% 不到 1 毫秒", relayed.typical - direct.typical < 1.0)
    );
    println!(
        "  其中多走一跳本身的（对照减直接连）：50% {:.3}、每秒 99% 的中位数 {:.3} 毫秒",
        control.at(0.5) - direct.at(0.5),
        control.typical - direct.typical
    );
    println!(
        "  服务的 CPU：一个核的 {cpu:.1}%{}；对照 {control_cpu:.1}%；服务的内存最高 {:.1} MB",
        verdict("不到 20%", cpu < 20.0),
        peak / MB
    );
    println!("  压测自己的 CPU：经过服务时 {client:.1}%，直接连时 {direct_cpu:.1}%");
    Ok(())
}

/// 平常的量不经过服务跑一遍：直接连，或者中间插对照用的转发进程。返回延迟，和压测自己（有对照时是对照）的 CPU。
/// 房主那头是一个成员一条连接，几条合起来的节奏和一个房主的一样
async fn baseline(
    options: &Options,
    crew: &Crew,
    seconds: u32,
    control: bool,
) -> Outcome<(Latency, f64)> {
    let each = seconds * PER_SECOND;
    let (hosts, members, middle) = crew.direct(options, control).await?;
    let board = Board::new(ROOMS * MEMBERS, hosts.len() + members.len());
    let pace = |end: &End| {
        if end.member {
            return (phase(end.number), each, EVERY);
        }
        // 一个房主的 each 条轮着给成员：这条连接第几个轮到、一共轮到几条
        let turns = MEMBERS as u32;
        let turn = end.number as u32 % turns;
        let first = phase(end.number / MEMBERS) + EVERY * turn;
        (first, (each + turns - 1 - turn) / turns, EVERY * turns)
    };
    let start = Instant::now() + SOON;
    let work = crew.paced(&board, hosts, members, start, pace);
    sleep_until(start).await;
    let pid = middle.as_ref().map_or(std::process::id(), Process::id);
    let before = Usage::of(pid)?;
    let length = Duration::from_secs(seconds.into());
    board.sleep(length).await?;
    let cpu = Usage::of(pid)?.percent(&before, length);
    let total = (ROOMS * (MEMBERS + 1)) as u64 * u64::from(each);
    Ok((Latency::new(work.finish(&board, total).await?), cpu))
}

async fn flood(options: &Options, crew: &Crew) -> Outcome<()> {
    let seconds = options.seconds.unwrap_or(10);
    println!(
        "灌满：1 个房间，房主和 {MEMBERS} 个成员互发 {SMALL} 字节的，{seconds} 秒；\
         每一路最多 {WINDOW} 条在路上"
    );
    let service = Service::start(
        options,
        &["--rate-kb", "100000000", "--burst-kb", "100000000"],
    )?;
    let (hosts, members) = crew.through(&service, 1, 128 * 1024).await?;
    let board = Board::new(MEMBERS, hosts.len() + members.len());
    let (stop, _) = watch::channel(false);
    let mut tasks = Vec::new();
    for (runtime, ends) in [(&crew.hosts, hosts), (&crew.members, members)] {
        for end in ends {
            tasks.push(runtime.spawn(pour(end, board.clone(), stop.subscribe())));
        }
    }
    // 头一秒不算
    board.sleep(Duration::from_secs(1)).await?;
    let length = Duration::from_secs(seconds.into());
    let (before, mine) = (service.usage()?, Usage::of(std::process::id())?);
    let (from, since) = (board.received(), Instant::now());
    let peak = service.watch(length, &board).await?;
    let (count, spent) = (board.received() - from, since.elapsed());
    let cpu = service.usage()?.percent(&before, spent);
    let client = Usage::of(std::process::id())?.percent(&mine, spent);
    board.pouring.store(false, Ordering::Relaxed);
    let work = Work {
        stop,
        paced: Vec::new(),
        poured: tasks,
    };
    work.finish(&board, 0).await?;
    service.alive()?;

    let rate = count as f64 / spent.as_secs_f64();
    println!(
        "  每秒转发 {:.1} 万条{}；一共 {} 条，都收到、没乱",
        rate / 1e4,
        verdict("10 万条以上", rate >= 1e5),
        board.received()
    );
    println!(
        "  服务的 CPU：一个核的 {cpu:.0}%（一条 {:.2} 微秒）；内存最高 {:.1} MB",
        cpu / 100.0 / rate * 1e6,
        peak / MB
    );
    println!("  压测自己的 CPU：{client:.0}%");
    Ok(())
}

/// 平常：第 k 个人的第一条错开多久，大家均匀地铺在一个周期里
fn phase(k: usize) -> Duration {
    EVERY.mul_f64((k as f64 * 0.618_034).fract())
}

fn verdict(goal: &str, good: bool) -> String {
    format!("［目标 {goal}：{}］", if good { "到了" } else { "没到" })
}

// ---------- 服务和它的用量 ----------

const MB: f64 = 1024.0 * 1024.0;

/// 起的一个进程，丢掉就停
struct Process(Child);

impl Process {
    /// 起来，等它说在听哪个地址；没起来就没有
    fn start(command: &mut Command) -> Outcome<(Self, Option<SocketAddr>)> {
        let mut process = Self(command.stdout(Stdio::piped()).spawn()?);
        let mut line = String::new();
        if let Some(out) = process.0.stdout.take() {
            BufReader::new(out).read_line(&mut line)?;
        }
        let address = line.trim().strip_prefix("在听 ");
        Ok((process, address.and_then(|a| a.parse().ok())))
    }

    fn id(&self) -> u32 {
        self.0.id()
    }
}

impl Drop for Process {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

struct Service {
    child: Process,
    address: SocketAddr,
    code: String,
    dir: DataDir,
}

/// 临时的数据目录，丢掉就删
struct DataDir(PathBuf);

impl Drop for DataDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

impl Service {
    fn start(options: &Options, more: &[&str]) -> Outcome<Self> {
        // 这个程序在 target/release/examples 里，服务在上一层
        let me = std::env::current_exe()?;
        let bin = me
            .ancestors()
            .nth(2)
            .unwrap_or(Path::new("."))
            .join("game-bridge");
        if !bin.exists() {
            return Err(format!("没有 {}，用 just bench 跑", bin.display()).into());
        }
        let name = format!("game-bridge-bench-{}", std::process::id());
        let dir = DataDir(std::env::temp_dir().join(name));
        fs::create_dir_all(&dir.0)?;
        let out = Command::new(&bin)
            .args(["code", "--data"])
            .arg(&dir.0)
            .args(["add", "--days", "1"])
            .output()?;
        if !out.status.success() {
            return Err(String::from_utf8_lossy(&out.stderr).into());
        }
        let code = String::from_utf8_lossy(&out.stdout).trim().to_string();
        let mut serve = Command::new(&bin);
        serve
            .args(["serve", "--listen", "127.0.0.1:0", "--max-per-ip", "2000"])
            .args(["--threads", &options.threads.to_string(), "--data"])
            .arg(&dir.0)
            .args(more)
            .args(&options.serve)
            .stderr(fs::File::create(dir.0.join("log"))?);
        let (child, address) = Process::start(&mut serve)?;
        let Some(address) = address else {
            let log = fs::read_to_string(dir.0.join("log")).unwrap_or_default();
            return Err(format!("服务没起来：{log}").into());
        };
        Ok(Self {
            child,
            address,
            code,
            dir,
        })
    }

    fn usage(&self) -> Outcome<Usage> {
        Usage::of(self.child.id())
    }

    /// 等这么久，隔一会儿看一次内存，返回最高的；中途出错就不等了
    async fn watch(&self, length: Duration, board: &Board) -> Outcome<f64> {
        let end = Instant::now() + length;
        let mut peak = self.usage()?.memory;
        loop {
            let left = end.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(peak);
            }
            board.sleep(left.min(Duration::from_secs(1))).await?;
            peak = peak.max(self.usage()?.memory);
        }
    }

    /// 量完了服务还在、日志里没有不该有的
    fn alive(mut self) -> Outcome<()> {
        if let Some(status) = self.child.0.try_wait()? {
            return Err(format!("服务自己退了：{status}").into());
        }
        let log = fs::read_to_string(self.dir.0.join("log"))?;
        match log.lines().find(|l| l.starts_with("接不了")) {
            Some(line) => Err(line.into()),
            None => Ok(()),
        }
    }
}

/// 一个进程到现在用了多少 CPU（秒）、现在占多少内存（字节，常驻的）
struct Usage {
    cpu: f64,
    memory: f64,
}

impl Usage {
    /// Linux 读 /proc（ps 的 CPU 时间只到秒），别的用 ps（macOS 的到 0.01 秒）
    fn of(pid: u32) -> Outcome<Self> {
        let usage = if cfg!(target_os = "linux") {
            let stat = fs::read_to_string(format!("/proc/{pid}/stat"))?;
            let status = fs::read_to_string(format!("/proc/{pid}/status"))?;
            Self::from_proc(&stat, &status)
        } else {
            let out = Command::new("ps")
                .env("LC_ALL", "C")
                .args(["-o", "rss=,time=", "-p", &pid.to_string()])
                .output()?;
            Self::from_ps(&String::from_utf8_lossy(&out.stdout))
        };
        usage.ok_or_else(|| "取不到进程的 CPU 和内存".into())
    }

    fn from_proc(stat: &str, status: &str) -> Option<Self> {
        // 名字在括号里，可能有空格，从它后面数：utime、stime 是第 14、15 项，单位是 1/100 秒
        let mut fields = stat.rsplit_once(')')?.1.split_whitespace().skip(11);
        let user: f64 = fields.next()?.parse().ok()?;
        let system: f64 = fields.next()?.parse().ok()?;
        let rss = status.lines().find_map(|l| l.strip_prefix("VmRSS:"))?;
        let kb: f64 = rss.split_whitespace().next()?.parse().ok()?;
        Some(Self {
            cpu: (user + system) / 100.0,
            memory: kb * 1024.0,
        })
    }

    fn from_ps(text: &str) -> Option<Self> {
        let (kb, time) = text.trim().split_once(char::is_whitespace)?;
        let mut cpu = 0.0;
        for part in time.trim().split(':') {
            cpu = cpu * 60.0 + part.parse::<f64>().ok()?;
        }
        Some(Self {
            cpu,
            memory: kb.parse::<f64>().ok()? * 1024.0,
        })
    }

    /// 从 before 到现在用了一个核的百分之几
    fn percent(&self, before: &Self, length: Duration) -> f64 {
        (self.cpu - before.cpu) / length.as_secs_f64() * 100.0
    }
}

// ---------- 假的房主和成员 ----------

/// 一条连接
struct End {
    socket: Socket,
    lanes: Vec<Lane>,
    /// 是不是成员那头、是那一头的第几条
    member: bool,
    number: usize,
}

/// 一条连接上和对面一个人的来往，两个方向各一路
struct Lane {
    /// 房主那头的 2 个字节；成员那头、直接连的没有
    peer: Option<u16>,
    /// 发出去的、收进来的是哪一路
    out: usize,
    into: usize,
    sent: u32,
    got: u32,
    /// 对面的连接、自己的连接，各是 Board::wakes 里的第几个
    other: usize,
    me: usize,
}

/// 第 k 个成员的一路：上行 2k，下行 2k+1
fn lane(k: usize, member: bool, peer: Option<u16>, (me, other): (usize, usize)) -> Lane {
    let (up, down) = (2 * k, 2 * k + 1);
    let (out, into) = if member { (up, down) } else { (down, up) };
    Lane {
        peer,
        out,
        into,
        sent: 0,
        got: 0,
        other,
        me,
    }
}

/// 所有连接共用的计数
struct Board {
    origin: Instant,
    /// 每一路发了几条、收了几条
    sent: Vec<AtomicU32>,
    got: Vec<AtomicU32>,
    faults: Mutex<Vec<String>>,
    /// 灌满时用：还发不发
    pouring: AtomicBool,
    /// 叫醒发的：平常时是到点了，灌满时是对面收了
    wakes: Vec<Notify>,
}

impl Board {
    fn new(members: usize, ends: usize) -> Arc<Self> {
        let zeros = || (0..2 * members).map(|_| AtomicU32::new(0)).collect();
        Arc::new(Self {
            origin: Instant::now(),
            sent: zeros(),
            got: zeros(),
            faults: Mutex::default(),
            pouring: AtomicBool::new(true),
            wakes: (0..ends).map(|_| Notify::new()).collect(),
        })
    }

    fn now(&self) -> u64 {
        self.origin.elapsed().as_nanos() as u64
    }

    fn received(&self) -> u64 {
        total(&self.got)
    }

    fn fault(&self, what: String) {
        self.faults.lock().unwrap().push(what);
    }

    fn check(&self) -> Outcome<()> {
        let faults = self.faults.lock().unwrap();
        match faults.first() {
            Some(first) => Err(format!("{} 处不对，头一处：{first}", faults.len()).into()),
            None => Ok(()),
        }
    }

    async fn sleep(&self, length: Duration) -> Outcome<()> {
        sleep(length).await;
        self.check()
    }

    /// 等到发够了 want 条（0 是不核对发了几条）、每一路发的都收到了
    async fn settle(&self, want: u64) -> Outcome<()> {
        let start = Instant::now();
        loop {
            self.check()?;
            let sent = total(&self.sent);
            let pairs = self.sent.iter().zip(&self.got);
            let short = pairs
                .filter(|(s, g)| s.load(Ordering::Relaxed) != g.load(Ordering::Relaxed))
                .count();
            if short == 0 && (want == 0 || sent == want) {
                return Ok(());
            }
            if start.elapsed() > PATIENCE {
                return Err(format!(
                    "没收齐：该发 {want}，发了 {sent}，收到 {}，{short} 路对不上",
                    self.received()
                )
                .into());
            }
            sleep(Duration::from_millis(50)).await;
        }
    }
}

fn total(counts: &[AtomicU32]) -> u64 {
    counts
        .iter()
        .map(|n| u64::from(n.load(Ordering::Relaxed)))
        .sum()
}

/// 第几个字节该是什么
fn filler(lane: usize, seq: u32, k: usize) -> u8 {
    (lane as u32)
        .wrapping_mul(31)
        .wrapping_add(seq.wrapping_mul(7))
        .wrapping_add(k as u32) as u8
}

impl End {
    /// 往第 k 个人放一条，还没刷出去
    async fn feed(&mut self, k: usize, size: usize, board: &Board) -> bool {
        let lane = &mut self.lanes[k];
        let mut bytes = Vec::with_capacity(2 + size);
        if let Some(peer) = lane.peer {
            bytes.extend(peer.to_be_bytes());
        }
        bytes.extend(board.now().to_be_bytes());
        bytes.extend((lane.out as u32).to_be_bytes());
        bytes.extend(lane.sent.to_be_bytes());
        bytes.extend((HEAD..size).map(|k| filler(lane.out, lane.sent, k)));
        lane.sent += 1;
        board.sent[lane.out].store(lane.sent, Ordering::Relaxed);
        let done = self.socket.feed(Message::binary(bytes)).await;
        self.good(done, board)
    }

    async fn flush(&mut self, board: &Board) -> bool {
        let done = self.socket.flush().await;
        self.good(done, board)
    }

    fn good<E: std::fmt::Display>(&self, done: Result<(), E>, board: &Board) -> bool {
        if let Err(error) = &done {
            board.fault(format!("{} 发不出去：{error}", self.name()));
        }
        done.is_ok()
    }

    /// 收一条数据，核对，返回（是第几个人的，路上多少纳秒）；断了、不对都记下来，返回没有
    async fn next(&mut self, size: usize, board: &Board) -> Option<(usize, u64)> {
        loop {
            let what = match self.socket.next().await {
                Some(Ok(Message::Binary(bytes))) => match self.take(&bytes, size, board) {
                    Ok(got) => return Some(got),
                    Err(what) => what,
                },
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                // 建房之后成员一个个来
                Some(Ok(Message::Text(text))) if text.contains(r#""ev":"join""#) => continue,
                Some(Ok(other)) => format!("收到不该有的 {other:?}"),
                Some(Err(error)) => format!("断了：{error}"),
                None => "断了".into(),
            };
            board.fault(format!("{} {what}", self.name()));
            return None;
        }
    }

    fn take(&mut self, bytes: &[u8], size: usize, board: &Board) -> Result<(usize, u64), String> {
        let now = board.now();
        let mut peer = None;
        let mut body = bytes;
        if self.lanes[0].peer.is_some() {
            let (head, rest) = bytes.split_first_chunk().ok_or("收到的不到 2 个字节")?;
            peer = Some(u16::from_be_bytes(*head));
            body = rest;
        }
        let k = self.lanes.iter().position(|l| l.peer == peer);
        let k = k.ok_or_else(|| format!("收到不认识的号 {peer:?}"))?;
        let lane = &mut self.lanes[k];
        if body.len() != size {
            return Err(format!("收到 {} 字节，该是 {size}", body.len()));
        }
        let number = |from: usize| {
            body[from..from + 4]
                .iter()
                .fold(0, |n, b| n << 8 | *b as u32)
        };
        let sent = u64::from(number(0)) << 32 | u64::from(number(4));
        let (from, seq) = (number(8) as usize, number(12));
        if (from, seq) != (lane.into, lane.got) {
            return Err(format!(
                "收到第 {from} 路的第 {seq} 条，该是第 {} 路的第 {} 条",
                lane.into, lane.got
            ));
        }
        if !(HEAD..size).all(|k| body[k] == filler(from, seq, k)) {
            return Err(format!("第 {from} 路的第 {seq} 条内容不对"));
        }
        lane.got += 1;
        board.got[from].store(lane.got, Ordering::Relaxed);
        Ok((k, now.saturating_sub(sent)))
    }

    fn name(&self) -> String {
        let side = if self.member { "成员" } else { "房主" };
        format!("第 {} 个{side}", self.number)
    }
}

/// 一条消息：第几秒收到的、路上多少纳秒
type Arrival = (u64, u64);

/// 按节奏发 count 条，轮着给每个人；收到的都核对
async fn stroll(
    mut end: End,
    board: Arc<Board>,
    first: Instant,
    (count, every): (u32, Duration),
    mut stop: watch::Receiver<bool>,
) -> Vec<Arrival> {
    let mut ages = Vec::new();
    let mut sent = 0;
    let me = end.lanes[0].me;
    loop {
        tokio::select! {
            biased;
            got = end.next(SIZE, &board) => match got {
                Some((_, age)) => ages.push((board.origin.elapsed().as_secs(), age)),
                None => return ages,
            },
            // 到点了由 metronome 叫醒
            () = board.wakes[me].notified() => {
                while sent < count && Instant::now() >= first + every * sent {
                    let to = sent as usize % end.lanes.len();
                    if !end.feed(to, SIZE, &board).await || !end.flush(&board).await {
                        return ages;
                    }
                    sent += 1;
                }
            }
            _ = stop.changed() => return ages,
        }
    }
}

/// 到点了叫醒该发的连接。tokio 的定时器只到 1 毫秒，会把 10–20 条挤在一个瞬间发出去，量出来的尾巴是挤出来的；
/// 真的人是散开的，所以另用一个线程按微秒的节奏来
fn metronome(board: Arc<Board>, mut beats: Vec<(Instant, usize)>) {
    beats.sort_unstable();
    std::thread::spawn(move || {
        for (at, end) in beats {
            let left = at.saturating_duration_since(Instant::now());
            if !left.is_zero() {
                std::thread::sleep(left);
            }
            board.wakes[end].notify_one();
        }
    });
}

/// 尽量快地发：每一路在路上的不超过 WINDOW 条，对面收了接着发
async fn pour(mut end: End, board: Arc<Board>, mut stop: watch::Receiver<bool>) {
    let me = end.lanes[0].me;
    loop {
        let mut busy = false;
        if board.pouring.load(Ordering::Relaxed) {
            for k in 0..end.lanes.len() {
                let lane = &end.lanes[k];
                let flying = lane.sent - board.got[lane.out].load(Ordering::Relaxed);
                for _ in flying..WINDOW {
                    busy = true;
                    if !end.feed(k, SMALL, &board).await {
                        return;
                    }
                }
            }
            if busy && !end.flush(&board).await {
                return;
            }
        }
        // 已经到了的都收掉，再叫醒对面
        let mut heard = vec![false; end.lanes.len()];
        while let Some(got) = end.next(SMALL, &board).now_or_never() {
            let Some((k, _)) = got else { return };
            heard[k] = true;
            busy = true;
        }
        if !busy {
            tokio::select! {
                got = end.next(SMALL, &board) => match got {
                    Some((k, _)) => heard[k] = true,
                    None => return,
                },
                () = board.wakes[me].notified() => {}
                _ = stop.changed() => return,
            }
        }
        for (lane, _) in end.lanes.iter().zip(heard).filter(|(_, heard)| *heard) {
            board.wakes[lane.other].notify_one();
        }
    }
}

/// 每条消息路上多久
struct Latency {
    /// 整段的，从小到大
    all: Vec<u64>,
    /// 每一秒各算一个 99%，它们的中位数，毫秒
    typical: f64,
}

impl Latency {
    fn new(arrivals: Vec<Arrival>) -> Self {
        let mut seconds: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
        for (second, age) in &arrivals {
            seconds.entry(*second).or_default().push(*age);
        }
        let mut each: Vec<u64> = Vec::new();
        for ages in seconds.values_mut() {
            ages.sort_unstable();
            each.push(rank(ages, 0.99));
        }
        each.sort_unstable();
        let mut all: Vec<u64> = arrivals.into_iter().map(|(_, age)| age).collect();
        all.sort_unstable();
        Self {
            all,
            typical: millis(rank(&each, 0.5)),
        }
    }

    fn at(&self, part: f64) -> f64 {
        millis(rank(&self.all, part))
    }

    fn print(&self, name: &str) {
        let [a, b, c, d] = [0.5, 0.99, 0.999, 1.0].map(|part| self.at(part));
        println!(
            "    {name}  {a:>7.3} {b:>7.3} {c:>7.3} {d:>7.3}   {:>7.3}",
            self.typical
        );
    }
}

/// 从小到大排好的里面，排在这个比例上的
fn rank(sorted: &[u64], part: f64) -> u64 {
    let k = (sorted.len() as f64 * part).ceil() as usize;
    sorted[k.clamp(1, sorted.len()) - 1]
}

fn millis(nanos: u64) -> f64 {
    nanos as f64 / 1e6
}

// ---------- 连上、起任务 ----------

/// 房主和成员各在一个运行时里
struct Crew {
    hosts: Runtime,
    members: Runtime,
}

/// 正在跑的连接
struct Work {
    stop: watch::Sender<bool>,
    paced: Vec<JoinHandle<Vec<Arrival>>>,
    poured: Vec<JoinHandle<()>>,
}

impl Work {
    /// 等收齐了再停
    async fn finish(self, board: &Board, want: u64) -> Outcome<Vec<Arrival>> {
        board.settle(want).await?;
        self.stop.send_replace(true);
        let mut ages = Vec::new();
        for task in self.paced {
            ages.append(&mut task.await?);
        }
        for task in self.poured {
            task.await?;
        }
        Ok(ages)
    }
}

impl Crew {
    /// 经过服务的：建 rooms 个房间，每个进 MEMBERS 个成员
    async fn through(
        &self,
        service: &Service,
        rooms: usize,
        buffer: usize,
    ) -> Outcome<(Vec<End>, Vec<End>)> {
        let hello = |mut hello: Value| {
            hello["v"] = json!(1);
            hello["app"] = json!("bench");
            hello["code"] = json!(service.code);
            hello
        };
        let address = service.address;
        let creates = (0..rooms).map(|_| {
            let hello = hello(json!({"op": "create", "most": MEMBERS}));
            enter(address, hello, buffer)
        });
        let created = in_batches(self.hosts.handle(), creates).await?;
        let joins = (0..rooms * MEMBERS).map(|k| {
            let room = &created[k / MEMBERS].1["room"];
            enter(address, hello(json!({"op": "join", "room": room})), buffer)
        });
        let joined = in_batches(self.members.handle(), joins).await?;

        let mut hosts: Vec<End> = Vec::new();
        for (number, (socket, _)) in created.into_iter().enumerate() {
            hosts.push(End {
                socket,
                lanes: Vec::new(),
                member: false,
                number,
            });
        }
        let mut members = Vec::new();
        for (number, (socket, answer)) in joined.into_iter().enumerate() {
            let peer = answer["peer"].as_u64().ok_or("答复里没有号")? as u16;
            let (host, me) = (number / MEMBERS, rooms + number);
            let lanes = &mut hosts[host].lanes;
            lanes.push(lane(number, false, Some(peer), (host, me)));
            members.push(End {
                socket,
                lanes: vec![lane(number, true, None, (me, host))],
                member: true,
                number,
            });
        }
        Ok((hosts, members))
    }

    /// 不经过服务的：平常那么多成员，各和自己的房主连一条；control 是中间插对照用的转发进程
    async fn direct(
        &self,
        options: &Options,
        control: bool,
    ) -> Outcome<(Vec<End>, Vec<End>, Option<Process>)> {
        let count = ROOMS * MEMBERS;
        let (tell, told) = tokio::sync::oneshot::channel();
        let accept = self.hosts.spawn(async move {
            let listener = TcpListener::bind("127.0.0.1:0").await?;
            let _ = tell.send(listener.local_addr()?);
            let mut sockets = Vec::new();
            for _ in 0..count {
                let (stream, _) = listener.accept().await?;
                sockets.push(tokio::spawn(greet(stream)));
            }
            let mut ends = Vec::new();
            for socket in sockets {
                let (socket, k) = socket.await??;
                ends.push(End {
                    socket,
                    lanes: vec![lane(k, false, None, (k, count + k))],
                    member: false,
                    number: k,
                });
            }
            Outcome::Ok(ends)
        });
        let mut address = told.await?;
        let mut middle = None;
        if control {
            let mut command = Command::new(std::env::current_exe()?);
            command
                .args(["--forward", &address.to_string()])
                .args(["--threads", &options.threads.to_string()]);
            let (process, near) = Process::start(&mut command)?;
            address = near.ok_or("对照用的转发进程没起来")?;
            middle = Some(process);
        }
        let dials = (0..count).map(|k| async move {
            let mut socket = dial(address, 8 * 1024).await?;
            socket.send(Message::text(k.to_string())).await?;
            Ok(End {
                socket,
                lanes: vec![lane(k, true, None, (count + k, k))],
                member: true,
                number: k,
            })
        });
        let members = in_batches(self.members.handle(), dials).await?;
        Ok((timeout(PATIENCE, accept).await???, members, middle))
    }

    /// 每条连接起一个任务，按 pace 给的（第一条在 start 之后多久，一共几条，隔多久）发
    fn paced(
        &self,
        board: &Arc<Board>,
        hosts: Vec<End>,
        members: Vec<End>,
        start: Instant,
        pace: impl Fn(&End) -> (Duration, u32, Duration),
    ) -> Work {
        let (stop, _) = watch::channel(false);
        let mut paced = Vec::new();
        let mut beats = Vec::new();
        for (runtime, ends) in [(&self.hosts, hosts), (&self.members, members)] {
            for end in ends {
                let (first, count, every) = pace(&end);
                let (first, stop) = (start + first, stop.subscribe());
                let me = end.lanes[0].me;
                beats.extend((0..count).map(|k| (first + every * k, me)));
                let task = stroll(end, board.clone(), first, (count, every), stop);
                paced.push(runtime.spawn(task));
            }
        }
        metronome(board.clone(), beats);
        Work {
            stop,
            paced,
            poured: Vec::new(),
        }
    }
}

/// 在这个运行时里一批一批地做完，结果照原来的顺序。socket 归连上时的那个运行时管
async fn in_batches<T: Send + 'static>(
    runtime: &Handle,
    jobs: impl Iterator<Item = impl Future<Output = Outcome<T>> + Send + 'static>,
) -> Outcome<Vec<T>> {
    let mut jobs = jobs.peekable();
    let mut done = Vec::new();
    while jobs.peek().is_some() {
        let batch: Vec<_> = jobs
            .by_ref()
            .take(AT_ONCE)
            .map(|job| runtime.spawn(async { timeout(PATIENCE, job).await? }))
            .collect();
        for job in batch {
            done.push(job.await??);
        }
    }
    Ok(done)
}

fn socket_options(buffer: usize) -> WebSocketConfig {
    WebSocketConfig::default().read_buffer_size(buffer)
}

/// 关的时候直接重置：不然每条都占着一个临时端口几十秒，连着跑几遍端口就用完了。关之前数都核对过了
async fn connect(address: SocketAddr) -> std::io::Result<TcpStream> {
    let stream = TcpStream::connect(address).await?;
    stream.set_nodelay(true)?;
    stream.set_zero_linger()?;
    Ok(stream)
}

async fn dial(address: SocketAddr, buffer: usize) -> Outcome<Socket> {
    let stream = connect(address).await?;
    let url = format!("ws://{address}");
    let options = Some(socket_options(buffer));
    Ok(client_async_with_config(url, stream, options).await?.0)
}

/// 直接连的那一遍里房主那头：接下来，第一帧说自己是第几个成员
async fn greet(stream: TcpStream) -> Outcome<(Socket, usize)> {
    stream.set_nodelay(true)?;
    let mut socket = accept_async_with_config(stream, Some(socket_options(8 * 1024))).await?;
    let first = socket.next().await.ok_or("断了")??;
    Ok((socket, first.to_text()?.parse()?))
}

/// 连上服务、握手，返回答复
async fn enter(address: SocketAddr, hello: Value, buffer: usize) -> Outcome<(Socket, Value)> {
    let mut socket = dial(address, buffer).await?;
    socket.send(Message::text(hello.to_string())).await?;
    let first = socket.next().await.ok_or("没有答复就断了")??;
    let answer: Value = serde_json::from_str(first.to_text()?)?;
    if answer["ok"] != true {
        return Err(format!("握手没成：{answer}").into());
    }
    Ok((socket, answer))
}
