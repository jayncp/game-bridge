//! 一条连接写的那一头：等着发的队列、写的任务、怎么关。
//!
//! 别的任务手里拿着 Link，往队列里放；写的任务把攒着的几帧一次写出去。内容是引用计数的缓冲区，从收到到写出去不拷贝：
//! 帧头和给房主的 2 个字节写在另一小块里，用向量写和内容一起出去。

use std::io::{self, IoSlice};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

use bytes::Bytes;
use tokio::io::AsyncWriteExt;
use tokio::net::tcp::OwnedWriteHalf;
use tokio::sync::{Notify, mpsc, watch};
use tokio::time::{MissedTickBehavior, interval_at, sleep, sleep_until};
use tokio_tungstenite::tungstenite::protocol::frame::FrameHeader;
use tokio_tungstenite::tungstenite::protocol::frame::coding::{Control, Data, OpCode};

use crate::Config;

/// 为什么关：WebSocket 的关闭码和一个英文的词（docs/protocol.md 的表）
#[derive(Clone, Copy, PartialEq)]
pub struct Reason {
    pub code: u16,
    pub text: &'static str,
}

const fn reason(code: u16, text: &'static str) -> Reason {
    Reason { code, text }
}

pub const DONE: Reason = reason(1000, "");
pub const PROTOCOL: Reason = reason(1002, "protocol_error");
pub const TOO_BIG: Reason = reason(1009, "too_big");
/// 握手没成，词换成错误的名字
pub const REFUSED: u16 = 4000;
pub const HANDSHAKE_TIMEOUT: Reason = reason(4001, "handshake_timeout");
pub const BAD_FRAME: Reason = reason(4002, "bad_frame");
pub const TOO_FAST: Reason = reason(4003, "too_fast");
pub const TOO_SLOW: Reason = reason(4004, "too_slow");
pub const NO_REPLY: Reason = reason(4005, "no_reply");
pub const KICKED: Reason = reason(4010, "kicked");
pub const ROOM_CLOSED: Reason = reason(4011, "room_closed");
pub const HOST_GONE: Reason = reason(4012, "host_gone");
pub const REPLACED: Reason = reason(4013, "replaced");
pub const CODE_REMOVED: Reason = reason(4014, "code_removed");

/// 一次最多一起写几帧
const BATCH: usize = 64;
/// 算队列多大时，每一帧除了内容再加这么多（帧头和记账的），不然空的帧能无限攒
const OVERHEAD: usize = 64;

pub enum Body {
    Text(Bytes),
    /// 数据。from 是成员的号：发给房主时写在内容前面
    Data {
        from: Option<u16>,
        bytes: Bytes,
    },
    Pong(Bytes),
    /// 前面的都发完再关
    Close(Reason),
}

impl Body {
    /// 关闭不占队列的地方（一条连接只放得进一个）：队列快满时也要排在后面发，不能把前面的挤掉
    fn size(&self) -> usize {
        match self {
            Body::Text(b) | Body::Pong(b) | Body::Data { bytes: b, .. } => OVERHEAD + b.len(),
            Body::Close(_) => 0,
        }
    }
}

struct Item {
    /// 什么时候才能发（serve --delay），平时没有
    due: Option<Instant>,
    body: Body,
}

pub struct Link {
    queue: mpsc::UnboundedSender<Item>,
    /// 队列里（含正在写的）有多少字节、最多多少
    queued: AtomicUsize,
    most: usize,
    delay: Option<Duration>,
    end: OnceLock<Reason>,
    /// 叫醒读的任务：这条连接要关了
    pub wake: Notify,
    /// 叫醒写的任务：不等队列，马上关
    hurry: Notify,
    /// 它离开房间的事都办完了：leave 放进了房主的队列，占的体验码的数让出来了
    left: watch::Sender<bool>,
}

impl Link {
    pub fn new(config: &Config) -> (Arc<Self>, Inbox) {
        let (queue, inbox) = mpsc::unbounded_channel();
        let link = Self {
            queue,
            queued: AtomicUsize::new(0),
            most: config.queue_kb * 1024,
            delay: (config.delay > 0).then(|| Duration::from_millis(config.delay)),
            end: OnceLock::new(),
            wake: Notify::new(),
            hurry: Notify::new(),
            left: watch::Sender::new(false),
        };
        (Arc::new(link), Inbox(inbox))
    }

    /// 为什么关的；没有就是还开着
    pub fn ended(&self) -> Option<Reason> {
        self.end.get().copied()
    }

    /// 放进队列。对面收得太慢、队列满了就断开它：不能只丢一条
    pub fn send(&self, body: Body) {
        if self.end.get().is_none() && !self.push(body, self.delay) {
            self.abort(TOO_SLOW);
        }
    }

    /// 握手的答复，不受 --delay 管。放不进去（握手之前的 pong 把队列占满了）就断开
    pub fn answer(&self, text: String) {
        if !self.push(Body::Text(text.into()), None) {
            self.abort(TOO_SLOW);
        }
    }

    fn push(&self, body: Body, delay: Option<Duration>) -> bool {
        let size = body.size();
        if self.queued.fetch_add(size, Ordering::Relaxed) + size > self.most {
            self.queued.fetch_sub(size, Ordering::Relaxed);
            return false;
        }
        let due = delay.map(|delay| Instant::now() + delay);
        self.queue.send(Item { due, body }).is_ok()
    }

    /// 已经放进队列的发完再关，之后的不收了
    pub fn close(&self, why: Reason) {
        if self.end.set(why).is_ok() {
            if !self.push(Body::Close(why), self.delay) {
                self.hurry.notify_one();
            }
            self.wake.notify_one();
        }
    }

    /// 离开房间的事办完了
    pub fn mark_left(&self) {
        self.left.send_replace(true);
    }

    /// 成员带着 old 重连：关掉老的这条（本来就在关的随它），等它离开房间的事办完。
    /// 只等它的任务醒过来收个尾，不等网络
    pub async fn replace(&self) {
        if self.ended().is_none() {
            self.abort(REPLACED);
        }
        // 发的那头就在自己手里，不会出错
        let _ = self.left.subscribe().wait_for(|left| *left).await;
    }

    /// 马上关，队列里的不要了
    pub fn abort(&self, why: Reason) {
        let _ = self.end.set(why);
        self.hurry.notify_one();
        self.wake.notify_one();
    }
}

/// 队列的另一头，交给写的任务
pub struct Inbox(mpsc::UnboundedReceiver<Item>);

/// 写的任务，写完关闭帧、或者写不出去了就结束
pub async fn write(
    out: OwnedWriteHalf,
    inbox: Inbox,
    link: Arc<Link>,
    ping: Duration,
    linger: Duration,
) {
    let mut writer = Writer {
        out,
        link: link.clone(),
        halfway: false,
    };
    let hurried = tokio::select! {
        biased;
        () = link.hurry.notified() => true,
        _ = writer.pump(inbox, ping, linger) => false,
    };
    // 一帧写到一半的，后面写什么对面都认不出来，只能直接断
    if hurried && !writer.halfway {
        let why = link.ended().unwrap_or(DONE);
        // 对面不收时这一句会一直等，外面有时限
        let _ = writer
            .frames(&[Item {
                due: None,
                body: Body::Close(why),
            }])
            .await;
    }
    let _ = writer.out.shutdown().await;
}

struct Writer {
    out: OwnedWriteHalf,
    link: Arc<Link>,
    /// 正写到一帧的中间
    halfway: bool,
}

impl Writer {
    async fn pump(&mut self, inbox: Inbox, ping: Duration, linger: Duration) -> io::Result<()> {
        let mut inbox = inbox.0;
        let mut items = Vec::new();
        let mut beat = interval_at(tokio::time::Instant::now() + ping, ping);
        beat.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                biased;
                _ = beat.tick() => self.raw(&[0x89, 0]).await?,
                n = inbox.recv_many(&mut items, BATCH) => {
                    if n == 0 {
                        return Ok(());
                    }
                    let closing = items.iter().position(|i| matches!(i.body, Body::Close(_)));
                    let batch = &items[..closing.unwrap_or(n)];
                    self.on_time(batch).await?;
                    if let Some(k) = closing {
                        wait_for(&items[k]).await;
                        sleep(linger).await;
                        return self.frames(&items[k..=k]).await;
                    }
                    let size: usize = items.iter().map(|i| i.body.size()).sum();
                    self.link.queued.fetch_sub(size, Ordering::Relaxed);
                    items.clear();
                }
            }
        }
    }

    /// 写这几帧；有 --delay 时一帧一帧等到时候
    async fn on_time(&mut self, items: &[Item]) -> io::Result<()> {
        let mut rest = items;
        while let Some(first) = rest.first() {
            wait_for(first).await;
            let now = first.due.map(|_| Instant::now());
            let ready = rest.iter().take_while(|i| i.due <= now).count().max(1);
            self.frames(&rest[..ready]).await?;
            rest = &rest[ready..];
        }
        Ok(())
    }

    /// 几帧一次写出去
    async fn frames(&mut self, items: &[Item]) -> io::Result<()> {
        // 每一帧的帧头（和成员的号、关闭的原因）都接在 heads 里，ends 是各自到哪
        let mut heads = Vec::with_capacity(items.len() * 12);
        let mut ends = Vec::with_capacity(items.len());
        for item in items {
            head(&mut heads, &item.body);
            ends.push(heads.len());
        }
        let mut slices = Vec::with_capacity(items.len() * 2);
        let mut start = 0;
        for (item, end) in items.iter().zip(&ends) {
            slices.push(IoSlice::new(&heads[start..*end]));
            start = *end;
            match &item.body {
                Body::Text(b) | Body::Pong(b) | Body::Data { bytes: b, .. } if !b.is_empty() => {
                    slices.push(IoSlice::new(b));
                }
                _ => {}
            }
        }
        let mut left = &mut slices[..];
        while !left.is_empty() {
            let n = self.out.write_vectored(left).await?;
            if n == 0 {
                return Err(io::ErrorKind::WriteZero.into());
            }
            self.halfway = true;
            IoSlice::advance_slices(&mut left, n);
        }
        self.halfway = false;
        Ok(())
    }

    async fn raw(&mut self, bytes: &[u8]) -> io::Result<()> {
        self.halfway = true;
        self.out.write_all(bytes).await?;
        self.halfway = false;
        Ok(())
    }
}

async fn wait_for(item: &Item) {
    if let Some(due) = item.due {
        sleep_until(due.into()).await;
    }
}

fn head(out: &mut Vec<u8>, body: &Body) {
    let (opcode, len) = match body {
        Body::Text(b) => (OpCode::Data(Data::Text), b.len()),
        Body::Data { from, bytes } => {
            let extra = if from.is_some() { 2 } else { 0 };
            (OpCode::Data(Data::Binary), bytes.len() + extra)
        }
        Body::Pong(b) => (OpCode::Control(Control::Pong), b.len()),
        Body::Close(why) => (OpCode::Control(Control::Close), 2 + why.text.len()),
    };
    let header = FrameHeader {
        opcode,
        ..FrameHeader::default()
    };
    header.format(len as u64, out).expect("写进内存不会失败");
    match body {
        Body::Data {
            from: Some(peer), ..
        } => out.extend_from_slice(&peer.to_be_bytes()),
        Body::Close(why) => {
            out.extend_from_slice(&why.code.to_be_bytes());
            out.extend_from_slice(why.text.as_bytes());
        }
        _ => {}
    }
}
