//! 限制：一共多少条、一个地址多少条、握手失败的次数、一条连接的流量。

use std::collections::{HashMap, VecDeque};
use std::io;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio::net::tcp::OwnedReadHalf;

use crate::Config;

/// 满了之后还能同时留这么多条，只用来告诉它们 full；再多的直接断开
const TURNED_AWAY: usize = 64;

/// 连接数和试错的次数。只在连上、断开、握手时用，转发时不碰
pub struct Gate {
    max_conns: usize,
    max_per_ip: usize,
    fail_max: usize,
    fail_window: Duration,
    fail_block: Duration,
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    total: usize,
    turned_away: usize,
    per_ip: HashMap<IpAddr, usize>,
    fails: HashMap<IpAddr, Fails>,
}

#[derive(Default)]
struct Fails {
    /// 最近几次失败的时间
    at: VecDeque<Instant>,
    /// 到什么时候为止都答 busy
    until: Option<Instant>,
}

/// 占着的一条连接，丢掉就让出来
pub struct Seat {
    gate: Arc<Gate>,
    ip: IpAddr,
    /// 满了：只告诉它 full
    pub over: bool,
}

impl Gate {
    pub fn new(config: &Config) -> Self {
        Self {
            max_conns: config.max_conns,
            max_per_ip: config.max_per_ip,
            fail_max: config.fail_max,
            fail_window: config.fail_window_secs,
            fail_block: config.fail_block_secs,
            state: Mutex::default(),
        }
    }

    /// 来了一条连接；没有时直接断开
    pub fn take(self: &Arc<Self>, ip: IpAddr) -> Option<Seat> {
        let mut state = self.state.lock().unwrap();
        let from_ip = state.per_ip.get(&ip).copied().unwrap_or(0);
        let over = state.total >= self.max_conns || from_ip >= self.max_per_ip;
        if over {
            if state.turned_away >= TURNED_AWAY {
                return None;
            }
            state.turned_away += 1;
        } else {
            state.total += 1;
            *state.per_ip.entry(ip).or_default() += 1;
        }
        let gate = self.clone();
        Some(Seat { gate, ip, over })
    }

    /// 这个地址试错太多，正被挡着
    pub fn busy(&self, ip: IpAddr) -> bool {
        let state = self.state.lock().unwrap();
        let until = state.fails.get(&ip).and_then(|f| f.until);
        until.is_some_and(|until| Instant::now() < until)
    }

    /// 记一次失败；到了上限就开始挡
    pub fn failed(&self, ip: IpAddr) {
        let now = Instant::now();
        let mut state = self.state.lock().unwrap();
        let fails = state.fails.entry(ip).or_default();
        fails.at.push_back(now);
        while fails
            .at
            .front()
            .is_some_and(|t| now - *t >= self.fail_window)
        {
            fails.at.pop_front();
        }
        if fails.at.len() >= self.fail_max {
            fails.at.clear();
            fails.until = Some(now + self.fail_block);
            eprintln!("{ip} 试错太多，{} 秒里都答 busy", self.fail_block.as_secs());
        }
    }

    /// 清掉过了时候的试错记录，隔一会儿调一次
    pub fn tidy(&self) {
        let now = Instant::now();
        self.state.lock().unwrap().fails.retain(|_, fails| {
            fails.until.is_some_and(|until| now < until)
                || fails.at.back().is_some_and(|t| now - *t < self.fail_window)
        });
    }
}

impl Drop for Seat {
    fn drop(&mut self) {
        let mut state = self.gate.state.lock().unwrap();
        if self.over {
            state.turned_away -= 1;
            return;
        }
        state.total -= 1;
        if let Some(n) = state.per_ip.get_mut(&self.ip) {
            *n -= 1;
            if *n == 0 {
                state.per_ip.remove(&self.ip);
            }
        }
    }
}

/// 一条连接读的那一头：数着流量，记着最后一次有回音的时间。
/// WebSocket 的库读的时候会顺手写（回 pong、回关闭），写的那一头不归它管，这里都丢掉，由 link.rs 写。
pub struct Meter {
    inner: OwnedReadHalf,
    /// 每秒长多少字节、最多攒多少、现在还有多少
    rate: f64,
    burst: f64,
    left: f64,
    /// 最后一次收到东西
    pub heard: Instant,
    /// 流量超了：之后读都是错
    pub over: bool,
}

impl Meter {
    pub fn new(inner: OwnedReadHalf, config: &Config) -> Self {
        let burst = config.burst_kb as f64 * 1024.0;
        Self {
            inner,
            rate: config.rate_kb as f64 * 1024.0,
            burst,
            left: burst,
            heard: Instant::now(),
            over: false,
        }
    }

    pub fn into_inner(self) -> OwnedReadHalf {
        self.inner
    }
}

impl AsyncRead for Meter {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        let this = self.get_mut();
        let before = buf.filled().len();
        std::task::ready!(Pin::new(&mut this.inner).poll_read(cx, buf))?;
        let n = buf.filled().len() - before;
        if n > 0 {
            let now = Instant::now();
            let grown = (now - this.heard).as_secs_f64() * this.rate;
            this.left = (this.left + grown).min(this.burst) - n as f64;
            this.heard = now;
            if this.left < 0.0 {
                this.over = true;
                return Poll::Ready(Err(io::Error::other("流量超了")));
            }
        }
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Meter {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        Poll::Ready(Ok(buf.len()))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_shutdown(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
