//! 监听、握手、一条连接从头到尾。

use std::error::Error;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Duration;

use bytes::Buf;
use futures_util::StreamExt;
use serde::Deserialize;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::time::{Instant, sleep, timeout, timeout_at};
use tokio_tungstenite::tungstenite::protocol::{Role, WebSocketConfig};
use tokio_tungstenite::tungstenite::{Error as WsError, Message};
use tokio_tungstenite::{WebSocketStream, accept_async_with_config};

use crate::Config;
use crate::codes::{CodeBook, ROOM_LEN, normalize};
use crate::limits::{Gate, Meter, Seat};
use crate::link::{
    self, BAD_FRAME, Body, DONE, HANDSHAKE_TIMEOUT, Link, NO_REPLY, PROTOCOL, REFUSED, ROOM_CLOSED,
    Reason, TOO_BIG, TOO_FAST,
};
use crate::room::{Hosting, Rooms, Roster, Session};

/// 协议的版本
const VERSION: u32 = 1;
/// 游戏的名字最多多少字节
const APP_MAX: usize = 64;
/// 一次读多少：空着的连接就占这么多
const READ_BUFFER: usize = 8 * 1024;
/// 要关的时候：队列里的最多再写这么久（--delay 和 --linger-ms 另加）、发了关闭之后等对面断开最多这么久
const FLUSH: Duration = Duration::from_secs(5);
const GOODBYE: Duration = Duration::from_secs(2);

type Socket = WebSocketStream<Meter>;

struct Server {
    config: Config,
    codes: CodeBook,
    rooms: Arc<Rooms>,
    gate: Arc<Gate>,
}

pub async fn run(config: Config) -> Result<(), Box<dyn Error>> {
    let codes = CodeBook::open(&config.data.dir)?;
    let listener = TcpListener::bind(config.listen)
        .await
        .map_err(|e| format!("听不了 {}：{e}", config.listen))?;
    // 测试从这一行认端口
    println!("在听 {}", listener.local_addr()?);
    eprintln!(
        "数据目录 {}，体验码 {} 个",
        config.data.dir.display(),
        codes.len()
    );
    if config.delay > 0 {
        eprintln!("调试：每一帧晚 {} 毫秒转发", config.delay);
    }
    let server = Arc::new(Server {
        codes,
        rooms: Arc::new(Rooms::new(config.hold_secs)),
        gate: Arc::new(Gate::new(&config)),
        config,
    });
    tokio::spawn(watch_codes(server.clone()));
    loop {
        match listener.accept().await {
            Ok((stream, from)) => {
                let ip = from.ip().to_canonical();
                if let Some(seat) = server.gate.take(ip) {
                    tokio::spawn(connection(server.clone(), stream, ip, seat));
                }
            }
            Err(error) => {
                // 多半是打开的文件数到了上限，等一等别空转
                eprintln!("接不了新的连接：{error}");
                sleep(Duration::from_millis(500)).await;
            }
        }
    }
}

async fn watch_codes(server: Arc<Server>) {
    loop {
        sleep(server.config.reload_secs).await;
        server.rooms.drop_codes(&server.codes.refresh());
        server.gate.tidy();
    }
}

/// 客户端发的第一帧
#[derive(Deserialize)]
struct Hello {
    v: u32,
    code: String,
    app: String,
    op: String,
    most: Option<u32>,
    room: Option<String>,
    /// 房主的，resume 时要
    token: Option<String>,
    /// 成员上一次 join 拿到的 token，join 时可以带
    old: Option<String>,
}

/// 握完手之后是谁
enum Side {
    Host(Hosting),
    Member { session: Arc<Session>, peer: u16 },
}

/// 握手成了
enum Admitted {
    /// check 答完就关
    Checked,
    /// 进了房间，用的是哪个体验码
    In { side: Side, code: String },
}

/// 一条连接，从连上到断开
async fn connection(server: Arc<Server>, stream: TcpStream, ip: IpAddr, seat: Seat) {
    let config = &server.config;
    let deadline = Instant::now() + config.handshake_secs;
    let _ = stream.set_nodelay(true);
    let frame = config.max_frame_kb * 1024;
    let options = WebSocketConfig::default()
        .read_buffer_size(READ_BUFFER)
        .max_message_size(Some(frame))
        .max_frame_size(Some(frame));
    let upgrade = accept_async_with_config(stream, Some(options));
    let Ok(Ok(upgraded)) = timeout_at(deadline, upgrade).await else {
        return;
    };
    // 握完 WebSocket 的手才拆成两头：读还是用库，写归 link.rs。
    // 库在升级时遇到提前发来的字节会拒绝，所以这里不会丢东西
    let (read, write) = upgraded.into_inner().into_split();
    let meter = Meter::new(read, config);
    let mut socket = WebSocketStream::from_raw_socket(meter, Role::Server, Some(options)).await;
    let (link, inbox) = Link::new(config);
    let linger = Duration::from_millis(config.linger_ms);
    let writer = tokio::spawn(link::write(
        write,
        inbox,
        link.clone(),
        config.ping_secs,
        linger,
    ));

    match timeout_at(deadline, first(&mut socket, &link)).await {
        Err(_) => link.abort(HANDSHAKE_TIMEOUT),
        Ok(Err(why)) => link.abort(why),
        Ok(Ok(text)) => match server.admit(&text, ip, seat.over, &link).await {
            Err(error) => {
                link.answer(format!(r#"{{"ok":false,"error":"{error}"}}"#));
                link.close(Reason {
                    code: REFUSED,
                    text: error,
                });
            }
            Ok(Admitted::Checked) => link.close(DONE),
            Ok(Admitted::In { side, code }) => {
                server.relay(&mut socket, &link, &side).await;
                server.codes.leave(&code, &link);
                match side {
                    Side::Host(hosting) => server.rooms.host_gone(&hosting),
                    Side::Member { session, peer } => session.leave(peer),
                }
                link.mark_left();
            }
        },
    }
    let patience = FLUSH + linger + Duration::from_millis(config.delay);
    goodbye(socket, writer, patience).await;
}

/// 第一帧，要是文本。握手之前的 ping 也回：有的客户端一连上就发，没有回音它自己就断开了
async fn first(socket: &mut Socket, link: &Link) -> Result<String, Reason> {
    loop {
        match next(socket).await? {
            Message::Text(text) => return Ok(text.as_str().into()),
            Message::Ping(bytes) => link.send(Body::Pong(bytes)),
            Message::Pong(_) => {}
            _ => return Err(BAD_FRAME),
        }
    }
}

/// 收一条；对面断了、关了、写得不对都是 Err，里面是用什么原因关
async fn next(socket: &mut Socket) -> Result<Message, Reason> {
    match socket.next().await {
        Some(Ok(Message::Close(_))) | None => Err(DONE),
        Some(Ok(message)) => Ok(message),
        Some(Err(_)) if socket.get_ref().over => Err(TOO_FAST),
        Some(Err(WsError::Capacity(_))) => Err(TOO_BIG),
        Some(Err(WsError::Protocol(_) | WsError::Utf8(_))) => Err(PROTOCOL),
        Some(Err(_)) => Err(DONE),
    }
}

/// 等写的任务写完关闭帧，再等对面断开。这期间收到的都读掉不要：留着没读就关，对面可能连最后几帧都收不到
async fn goodbye(socket: Socket, writer: tokio::task::JoinHandle<()>, patience: Duration) {
    let mut read = socket.into_inner().into_inner();
    let stop = writer.abort_handle();
    let drain = async {
        let mut trash = [0u8; 1024];
        while read.read(&mut trash).await.is_ok_and(|n| n > 0) {}
    };
    tokio::pin!(drain);
    tokio::select! {
        () = &mut drain => {}
        written = timeout(patience, writer) => {
            if written.is_ok() {
                let _ = timeout(GOODBYE, drain).await;
            }
        }
    }
    stop.abort();
}

/// 进了房间的答复
fn granted(expires: u64, room: &str, peer: u16, token: &str) -> String {
    format!(r#"{{"ok":true,"expires":{expires},"room":"{room}","peer":{peer},"token":"{token}"}}"#)
}

impl Server {
    /// 握手。查的先后：格式、服务器满没满、试错太多、体验码、房间、码的人数、房间满没满
    async fn admit(
        &self,
        text: &str,
        ip: IpAddr,
        over: bool,
        link: &Arc<Link>,
    ) -> Result<Admitted, &'static str> {
        let hello = self.parse(text).ok_or("bad_request")?;
        if over {
            return Err("full");
        }
        if self.gate.busy(ip) {
            return Err("busy");
        }
        let done = self.enter(&hello, link).await;
        if let Err("bad_code" | "bad_room") = done {
            self.gate.failed(ip);
        }
        done
    }

    fn parse(&self, text: &str) -> Option<Hello> {
        let hello: Hello = serde_json::from_str(text).ok()?;
        let good = match hello.op.as_str() {
            "check" => true,
            "create" => {
                let most = hello.most?;
                (1..=u32::from(self.config.max_members)).contains(&most)
            }
            "join" => hello.room.is_some(),
            "resume" => hello.room.is_some() && hello.token.is_some(),
            _ => false,
        };
        let app = (1..=APP_MAX).contains(&hello.app.len());
        (hello.v == VERSION && app && good).then_some(hello)
    }

    async fn enter(&self, hello: &Hello, link: &Arc<Link>) -> Result<Admitted, &'static str> {
        let (code, info) = self.codes.check(&hello.code)?;
        let expires = info.expires;
        if hello.op == "check" {
            link.answer(format!(r#"{{"ok":true,"expires":{expires}}}"#));
            return Ok(Admitted::Checked);
        }
        let mut name = String::new();
        let mut replaced = None;
        if hello.op != "create" {
            let room = hello.room.as_deref().unwrap_or_default();
            name = normalize(room, ROOM_LEN).ok_or("bad_room")?;
            let token = hello.token.as_deref().filter(|_| hello.op == "resume");
            let host = self.rooms.look(&name, &hello.app, token)?;
            replaced = host.filter(|_| hello.op == "resume");
        }
        // 成员换了网络重连：老的连接可能还没被发现断了，先让它走
        if let ("join", Some(old)) = (hello.op.as_str(), &hello.old)
            && let Some(old) = self.rooms.member(&name, old)
        {
            old.replace().await;
        }
        self.codes.enter(&code, link, replaced.as_ref())?;
        let side = self.take_side(hello, &name, &code, expires, link);
        if side.is_err() {
            self.codes.leave(&code, link);
        }
        let side = side?;
        match &side {
            Side::Host(hosting) => {
                eprintln!(
                    "房间 {}：房主来了（{}，{}）",
                    hosting.room,
                    hello.op,
                    info.label()
                );
            }
            Side::Member { peer, .. } => {
                eprintln!("房间 {name}：成员 {peer} 来了（{}）", info.label());
            }
        }
        Ok(Admitted::In { side, code })
    }

    fn take_side(
        &self,
        hello: &Hello,
        name: &str,
        code: &str,
        expires: u64,
        link: &Arc<Link>,
    ) -> Result<Side, &'static str> {
        let answer = |hosting: &Hosting| granted(expires, &hosting.room, 0, &hosting.token);
        let hosting = match hello.op.as_str() {
            "join" => {
                let answer = |peer: u16, token: &str| granted(expires, name, peer, token);
                let (session, peer) = self.rooms.join(name, link, answer)?;
                return Ok(Side::Member { session, peer });
            }
            "resume" => self.rooms.resume(name, code, link, answer)?,
            _ => {
                // parse 里核对过，不会超
                let most = hello.most.unwrap_or(1) as u16;
                self.rooms.create(&hello.app, most, code, link, answer)
            }
        };
        Ok(Side::Host(hosting))
    }

    /// 转发，直到这条连接要关了
    async fn relay(&self, socket: &mut Socket, link: &Link, side: &Side) {
        let mut roster = match side {
            Side::Host(hosting) => Some(Roster::new(hosting.session.clone())),
            Side::Member { .. } => None,
        };
        let dead = self.config.dead_secs;
        // 到了时候才看最后一次回音是什么时候，不用每条消息都拨一次
        let alarm = sleep(dead);
        tokio::pin!(alarm);
        loop {
            let message = tokio::select! {
                biased;
                message = next(socket) => message,
                () = link.wake.notified() => return,
                () = &mut alarm => {
                    let until = socket.get_ref().heard + dead;
                    if until <= std::time::Instant::now() {
                        link.abort(NO_REPLY);
                        return;
                    }
                    alarm.as_mut().reset(until.into());
                    continue;
                }
            };
            // 已经在关了（被踢、房间没了）：它的消息不再转
            if link.ended().is_some() {
                return;
            }
            let handled = message.and_then(|message| match (message, side) {
                (Message::Ping(bytes), _) => {
                    link.send(Body::Pong(bytes));
                    Ok(())
                }
                (Message::Pong(_), _) => Ok(()),
                (Message::Binary(bytes), Side::Member { session, peer }) => {
                    let from = Some(*peer);
                    session.host.send(Body::Data { from, bytes });
                    Ok(())
                }
                (Message::Binary(mut bytes), Side::Host(_)) if bytes.len() >= 2 => {
                    let peer = bytes.get_u16();
                    if let Some(member) = roster.as_mut().and_then(|r| r.get(peer)) {
                        member.send(Body::Data { from: None, bytes });
                    }
                    Ok(())
                }
                (Message::Text(text), Side::Host(hosting)) => self.order(&text, link, hosting),
                _ => Err(BAD_FRAME),
            });
            if let Err(why) = handled {
                link.abort(why);
                return;
            }
        }
    }

    /// 房主的控制帧
    fn order(&self, text: &str, link: &Link, hosting: &Hosting) -> Result<(), Reason> {
        #[derive(Deserialize)]
        #[serde(tag = "op", rename_all = "lowercase")]
        enum Order {
            Kick { peer: u16 },
            Close,
        }
        match serde_json::from_str(text).map_err(|_| BAD_FRAME)? {
            Order::Kick { peer } => {
                hosting.session.kick(peer);
            }
            Order::Close => {
                self.rooms.close(hosting);
                link.close(ROOM_CLOSED);
                eprintln!("房间 {} 没了：房主关的", hosting.room);
            }
        }
        Ok(())
    }
}
