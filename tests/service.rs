//! 集成测试：每条起一个真的服务（随机端口、自己的数据目录），用 WebSocket 客户端连。

use std::fs;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use futures_util::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tokio::net::TcpStream;
use tokio::time::{sleep, timeout};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};

const BIN: &str = env!("CARGO_BIN_EXE_game-bridge");
const APP: &str = "magicqueue";
/// 等一件该发生的事最多这么久
const PATIENCE: Duration = Duration::from_secs(10);

// ---------- 服务 ----------

struct Service {
    child: Child,
    address: String,
    dir: PathBuf,
}

impl Service {
    /// 起服务；等待的时间都设小，args 接在后面，同名的以后面的为准
    fn start(args: &[&str]) -> Self {
        static COUNT: AtomicUsize = AtomicUsize::new(0);
        let n = COUNT.fetch_add(1, Ordering::Relaxed);
        let dir = PathBuf::from(env!("CARGO_TARGET_TMPDIR"))
            .join(format!("data-{}-{n}", std::process::id()));
        fs::create_dir_all(&dir).unwrap();
        let log = fs::File::create(dir.join("log")).unwrap();
        let mut full = vec!["--listen", "127.0.0.1:0"];
        for (name, value) in [("--reload-secs", "0.05"), ("--linger-ms", "50")] {
            if !args.contains(&name) {
                full.extend([name, value]);
            }
        }
        full.extend(args);
        let mut child = Command::new(BIN)
            .arg("serve")
            .arg("--data")
            .arg(&dir)
            .args(full)
            .stdout(Stdio::piped())
            .stderr(log)
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        let address = line.trim().strip_prefix("在听 ").expect("服务没起来");
        Self {
            address: address.into(),
            child,
            dir,
        }
    }

    /// 跑 code 的命令，返回成没成、打印了什么
    fn code(&self, args: &[&str]) -> (bool, String) {
        let out = Command::new(BIN)
            .args(["code", "--data"])
            .arg(&self.dir)
            .args(args)
            .output()
            .unwrap();
        let text = String::from_utf8(out.stdout).unwrap() + &String::from_utf8_lossy(&out.stderr);
        (out.status.success(), text.trim().into())
    }

    /// 发一个码，等到服务认得它
    async fn add(&self, args: &[&str]) -> String {
        self.change(&[&["add", "--days", "30"], args].concat())
            .await
    }

    /// 跑一条改体验码的命令，等到服务重读了，返回打印的
    async fn change(&self, args: &[&str]) -> String {
        let before = self.reloads().len();
        let (good, text) = self.code(args);
        assert!(good, "{text}");
        // 看日志等，不拿码去试：试错是要算次数的
        let want = format!(
            "重读了体验码：{} 个",
            self.code(&["list"]).1.lines().count() - 1
        );
        let start = Instant::now();
        loop {
            let reloads = self.reloads();
            if reloads.len() > before && reloads.last() == Some(&want) {
                return text;
            }
            assert!(start.elapsed() < PATIENCE, "服务没有重读体验码");
            sleep(Duration::from_millis(10)).await;
        }
    }

    /// 日志里每次重读的那一行
    fn reloads(&self) -> Vec<String> {
        let log = self.log();
        let lines = log.lines().filter(|l| l.starts_with("重读了"));
        lines.map(String::from).collect()
    }

    /// 等到 check 这个码的结果是 want（错误的名字）
    async fn until_check(&self, code: &str, want: &str) {
        let start = Instant::now();
        loop {
            let got = self.ask(json!({"code": code, "op": "check"})).await;
            if got["error"] == want {
                return;
            }
            assert!(start.elapsed() < PATIENCE, "一直是 {got}，等的是 {want}");
            sleep(Duration::from_millis(20)).await;
        }
    }

    async fn connect(&self) -> Peer {
        let url = format!("ws://{}", self.address);
        let (socket, _) = connect_async(url).await.unwrap();
        Peer(socket)
    }

    /// 连上、发第一帧（v、app 不给就补上）、收答复
    async fn hello(&self, mut hello: Value) -> (Peer, Value) {
        let mut peer = self.connect().await;
        for (key, value) in [("v", json!(1)), ("app", json!(APP))] {
            if hello.get(key).is_none() {
                hello[key] = value;
            }
        }
        peer.text(hello).await;
        let answer = peer.json().await;
        (peer, answer)
    }

    async fn ask(&self, hello: Value) -> Value {
        self.hello(hello).await.1
    }

    async fn create(&self, code: &str) -> Host {
        let hello = json!({"code": code, "op": "create", "most": 8});
        let (peer, answer) = self.hello(hello).await;
        Host::new(peer, &answer)
    }

    async fn resume(&self, code: &str, host: &Host) -> Host {
        let (room, token) = (&host.room, &host.token);
        let hello = json!({"code": code, "op": "resume", "room": room, "token": token});
        let (peer, answer) = self.hello(hello).await;
        Host::new(peer, &answer)
    }

    async fn join_ask(&self, code: &str, room: &str) -> (Peer, Value) {
        self.hello(json!({"code": code, "op": "join", "room": room}))
            .await
    }

    /// 带着上一次的 token 重连
    async fn rejoin_ask(&self, code: &str, room: &str, old: &str) -> (Peer, Value) {
        self.hello(json!({"code": code, "op": "join", "room": room, "old": old}))
            .await
    }

    /// 加入，两头都确认
    async fn join(&self, code: &str, host: &mut Host) -> (Peer, u16) {
        let (peer, answer) = self.join_ask(code, &host.room).await;
        assert_eq!(answer["ok"], true, "{answer}");
        assert_eq!(answer["room"], host.room.as_str());
        assert_ne!(answer["token"], host.token.as_str());
        let id = answer["peer"].as_u64().unwrap() as u16;
        assert_eq!(host.peer.json().await, json!({"ev": "join", "peer": id}));
        (peer, id)
    }

    fn log(&self) -> String {
        fs::read_to_string(self.dir.join("log")).unwrap()
    }
}

impl Drop for Service {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
        let _ = fs::remove_dir_all(&self.dir);
    }
}

// ---------- 客户端 ----------

struct Peer(WebSocketStream<MaybeTlsStream<TcpStream>>);

impl Peer {
    async fn text(&mut self, value: Value) {
        self.0.send(Message::text(value.to_string())).await.unwrap();
    }

    async fn data(&mut self, bytes: impl Into<Vec<u8>>) {
        self.0.send(Message::binary(bytes.into())).await.unwrap();
    }

    /// 下一帧，跳过 ping、pong
    async fn next(&mut self) -> Message {
        self.wait(|m| !m.is_ping() && !m.is_pong()).await
    }

    /// 下一个 pong 带的内容
    async fn pong(&mut self) -> Vec<u8> {
        self.wait(Message::is_pong).await.into_data().to_vec()
    }

    /// 等到要的那一帧，别的跳过；一共最多等 PATIENCE（心跳一直在来，不能每一帧重新算）
    async fn wait(&mut self, want: impl Fn(&Message) -> bool) -> Message {
        let wanted = async {
            loop {
                let message = self.0.next().await.expect("连接已经关了").unwrap();
                if want(&message) {
                    return message;
                }
            }
        };
        timeout(PATIENCE, wanted).await.expect("等了太久")
    }

    async fn json(&mut self) -> Value {
        match self.next().await {
            Message::Text(text) => serde_json::from_str(&text).unwrap(),
            other => panic!("要文本，收到 {other:?}"),
        }
    }

    async fn bytes(&mut self) -> Vec<u8> {
        match self.next().await {
            Message::Binary(bytes) => bytes.to_vec(),
            other => panic!("要数据，收到 {other:?}"),
        }
    }

    /// 接下来就该是关闭，核对关闭码和原因
    async fn closed(&mut self, code: u16, reason: &str) {
        match self.next().await {
            Message::Close(Some(frame)) => {
                assert_eq!(
                    (u16::from(frame.code), frame.reason.as_str()),
                    (code, reason)
                );
            }
            other => panic!("要关闭 {code}，收到 {other:?}"),
        }
    }

    /// 这么久里什么都没收到
    async fn silent(&mut self, millis: u64) {
        let got = timeout(Duration::from_millis(millis), self.next()).await;
        assert!(got.is_err(), "不该收到 {got:?}");
    }

    /// 像断网一样：不打招呼就没了
    fn vanish(self) {
        drop(self);
    }
}

struct Host {
    peer: Peer,
    room: String,
    token: String,
}

impl Host {
    fn new(peer: Peer, answer: &Value) -> Self {
        assert_eq!(answer["ok"], true, "{answer}");
        assert_eq!(answer["peer"], 0);
        Self {
            peer,
            room: answer["room"].as_str().unwrap().into(),
            token: answer["token"].as_str().unwrap().into(),
        }
    }

    async fn send(&mut self, to: u16, bytes: &[u8]) {
        self.peer.data([&to.to_be_bytes(), bytes].concat()).await;
    }

    /// 收一条数据：是谁发的、内容
    async fn got(&mut self) -> (u16, Vec<u8>) {
        let bytes = self.peer.bytes().await;
        (u16::from_be_bytes([bytes[0], bytes[1]]), bytes[2..].into())
    }

    async fn left(&mut self, id: u16) {
        assert_eq!(self.peer.json().await, json!({"ev": "leave", "peer": id}));
    }
}

fn error(name: &str) -> Value {
    json!({"ok": false, "error": name})
}

/// 看着随机、每次一样的内容
fn noise(len: usize, seed: u32) -> Vec<u8> {
    let mut x = seed.wrapping_mul(2_654_435_761) | 1;
    let mut step = || {
        x ^= x << 13;
        x ^= x >> 17;
        x ^= x << 5;
        x as u8
    };
    (0..len).map(|_| step()).collect()
}

// ---------- 房间和转发 ----------

#[tokio::test]
async fn 握手之前和之后的ping都回() {
    let service = Service::start(&[]);
    let code = service.add(&[]).await;
    let mut peer = service.connect().await;
    // 握手之前：有的客户端（Godot）一连上就发，没有回音它自己就断开了
    for (when, payload) in [("握手之前", "a"), ("握手之后", "b")] {
        peer.0.send(Message::Ping(payload.into())).await.unwrap();
        assert_eq!(peer.pong().await, payload.as_bytes(), "{when}");
        if when == "握手之前" {
            peer.text(json!({"v": 1, "app": APP, "code": code, "op": "create", "most": 2}))
                .await;
            assert_eq!(peer.json().await["ok"], true);
        }
    }
}

#[tokio::test]
async fn 建房和加入() {
    let service = Service::start(&[]);
    let code = service.add(&["--alias", "小明"]).await;
    let mut host = service.create(&code).await;
    assert_eq!(host.room.len(), 6);
    let (_a, first) = service.join(&code, &mut host).await;
    let (b, second) = service.join(&code, &mut host).await;
    assert_eq!((first, second), (1, 2));
    // 走了的号不再用
    b.vanish();
    host.left(2).await;
    assert_eq!(service.join(&code, &mut host).await.1, 3);
    // 房间码、体验码不分大小写，横线可有可无
    let loose = code.replace('-', "").to_lowercase();
    let (_, answer) = service.join_ask(&loose, &host.room.to_lowercase()).await;
    assert_eq!(answer["room"], host.room.as_str());
    assert!(answer["expires"].as_u64().unwrap() > 1_700_000_000);
}

#[tokio::test]
async fn 两个方向的转发_内容和顺序() {
    let service = Service::start(&["--rate-kb", "100000", "--burst-kb", "100000"]);
    let code = service.add(&[]).await;
    let mut host = service.create(&code).await;
    let (mut a, a_id) = service.join(&code, &mut host).await;
    let (mut b, b_id) = service.join(&code, &mut host).await;
    // 空的、帧头三种长度的边上、最大的（256 KB，给房主的方向另有 2 个字节）
    let sizes = [
        0, 1, 123, 124, 125, 126, 127, 5000, 65533, 65534, 65535, 65536, 262_142,
    ];
    for (k, size) in sizes.into_iter().enumerate() {
        let bytes = noise(size, k as u32);
        a.data(bytes.clone()).await;
        assert!(
            host.got().await == (a_id, bytes.clone()),
            "{size} 字节，给房主"
        );
        host.send(b_id, &bytes).await;
        assert!(b.bytes().await == bytes, "{size} 字节，给成员");
    }
    let whole = noise(262_144, 99);
    a.data(whole.clone()).await;
    assert!(host.got().await == (a_id, whole));

    // 很多条连着发，长短不一，两个成员交错
    let count = 3000u32;
    let message = |k: u32| [&k.to_be_bytes()[..], &noise(k as usize % 700, k)].concat();
    let up = async {
        for k in 0..count {
            a.data(message(k)).await;
            b.data(message(k)).await;
        }
    };
    let take = async {
        let mut seen = [0u32; 2];
        for _ in 0..count * 2 {
            let (from, bytes) = host.got().await;
            let k = &mut seen[usize::from(from) - 1];
            assert!(bytes == message(*k), "成员 {from} 的第 {k} 条");
            *k += 1;
        }
    };
    tokio::join!(up, take);
    let down = async {
        for k in 0..count {
            host.send(if k % 2 == 0 { a_id } else { b_id }, &message(k))
                .await;
        }
    };
    let take = async {
        for k in 0..count {
            let peer = if k % 2 == 0 { &mut a } else { &mut b };
            assert!(peer.bytes().await == message(k), "第 {k} 条");
        }
    };
    tokio::join!(down, take);
}

#[tokio::test]
async fn 成员之间不互通() {
    let service = Service::start(&[]);
    let code = service.add(&[]).await;
    let mut host = service.create(&code).await;
    let mut other = service.create(&code).await;
    let (mut a, a_id) = service.join(&code, &mut host).await;
    let (mut b, b_id) = service.join(&code, &mut host).await;
    // 成员写成"给 2 号"的样子也只是给房主的内容
    let fake = [&b_id.to_be_bytes()[..], b"hi"].concat();
    a.data(fake.clone()).await;
    assert_eq!(host.got().await, (a_id, fake));
    b.silent(100).await;
    // 不在的号、自己的号：不理；别的房间收不到
    host.send(99, b"x").await;
    host.send(0, b"x").await;
    host.send(a_id, b"ok").await;
    assert_eq!(a.bytes().await, b"ok");
    b.silent(50).await;
    other.peer.silent(50).await;
}

#[tokio::test]
async fn 踢人() {
    let service = Service::start(&[]);
    let code = service.add(&[]).await;
    let mut host = service.create(&code).await;
    let (mut a, a_id) = service.join(&code, &mut host).await;
    let (mut b, b_id) = service.join(&code, &mut host).await;
    host.send(a_id, b"bye").await;
    host.peer.text(json!({"op": "kick", "peer": a_id})).await;
    // 踢之前发的照样送到；房主照样收到一个 leave，而且只有一个
    assert_eq!(a.bytes().await, b"bye");
    a.closed(4010, "kicked").await;
    host.left(a_id).await;
    host.peer.text(json!({"op": "kick", "peer": a_id})).await;
    host.send(a_id, b"gone").await;
    b.data(*b"still").await;
    assert_eq!(host.got().await, (b_id, b"still".to_vec()));
}

#[tokio::test]
async fn 关房间() {
    let service = Service::start(&[]);
    let code = service.add(&[]).await;
    let mut host = service.create(&code).await;
    let (mut a, a_id) = service.join(&code, &mut host).await;
    host.send(a_id, b"last").await;
    host.peer.text(json!({"op": "close"})).await;
    assert_eq!(a.bytes().await, b"last");
    a.closed(4011, "room_closed").await;
    host.peer.closed(4011, "room_closed").await;
    // 马上没了，不留
    assert_eq!(
        service.join_ask(&code, &host.room).await.1,
        error("bad_room")
    );
}

#[tokio::test]
async fn 房主断了再回来() {
    let service = Service::start(&["--hold-secs", "5", "--fail-max", "2"]);
    let code = service.add(&[]).await;
    let mut host = service.create(&code).await;
    let (mut a, _) = service.join(&code, &mut host).await;
    let Host { peer, room, token } = host;
    peer.vanish();
    a.closed(4012, "host_gone").await;
    // 房间还留着、房主不在：答 no_host，不算试错（试错只让 2 次）
    for _ in 0..3 {
        assert_eq!(service.join_ask(&code, &room).await.1, error("no_host"));
    }
    // token 不对
    let wrong = json!({"code": code, "op": "resume", "room": room, "token": "x"});
    assert_eq!(service.ask(wrong).await, error("bad_room"));
    let hello = json!({"code": code, "op": "resume", "room": room, "token": token});
    let (peer, answer) = service.hello(hello).await;
    let mut back = Host::new(peer, &answer);
    assert_eq!((&back.room, &back.token), (&room, &token));
    // 号接着往下排
    let (mut a, id) = service.join(&code, &mut back).await;
    assert_eq!(id, 2);
    back.send(id, b"again").await;
    assert_eq!(a.bytes().await, b"again");
}

#[tokio::test]
async fn 房主没回来房间就没了() {
    let service = Service::start(&["--hold-secs", "0.3"]);
    let code = service.add(&[]).await;
    let host = service.create(&code).await;
    let (room, token) = (host.room, host.token);
    host.peer.vanish();
    sleep(Duration::from_millis(800)).await;
    assert_eq!(service.join_ask(&code, &room).await.1, error("bad_room"));
    let hello = json!({"code": code, "op": "resume", "room": room, "token": token});
    assert_eq!(service.ask(hello).await, error("bad_room"));
}

#[tokio::test]
async fn 房主回来过就不再倒数() {
    let service = Service::start(&["--hold-secs", "0.6"]);
    let code = service.add(&[]).await;
    let host = service.create(&code).await;
    let (room, token) = (host.room, host.token);
    host.peer.vanish();
    // 等服务看到它断了
    let start = Instant::now();
    while service.join_ask(&code, &room).await.1 != error("no_host") {
        assert!(start.elapsed() < PATIENCE);
    }
    let hello = json!({"code": code, "op": "resume", "room": room, "token": token});
    let (peer, answer) = service.hello(hello).await;
    let mut back = Host::new(peer, &answer);
    sleep(Duration::from_millis(1000)).await;
    service.join(&code, &mut back).await;
}

#[tokio::test]
async fn 房主回来时顶掉老的连接() {
    let service = Service::start(&[]);
    // 码只让连一条：老的那条让出来的位置给新的
    let code = service.add(&["--max", "1"]).await;
    let guest = service.add(&[]).await;
    let mut old = service.create(&code).await;
    let (mut a, _) = service.join(&guest, &mut old).await;
    let mut new = service.resume(&code, &old).await;
    old.peer.closed(4013, "replaced").await;
    a.closed(4012, "host_gone").await;
    let (mut a, id) = service.join(&guest, &mut new).await;
    new.send(id, b"hi").await;
    assert_eq!(a.bytes().await, b"hi");
}

#[tokio::test]
async fn 游戏不一样进不去() {
    let service = Service::start(&[]);
    let code = service.add(&[]).await;
    let host = service.create(&code).await;
    let hello = json!({"code": code, "app": "other", "op": "join", "room": host.room});
    assert_eq!(service.ask(hello).await, error("bad_room"));
}

#[tokio::test]
async fn 格式不对的() {
    let service = Service::start(&["--max-members", "8", "--fail-max", "2"]);
    let code = service.add(&[]).await;
    let bad = [
        json!({"code": code, "op": "dance"}),
        json!({"code": code, "op": "check", "v": 2}),
        json!({"code": code, "op": "check", "app": ""}),
        json!({"op": "check"}),
        json!({"code": code, "op": "create"}),
        json!({"code": code, "op": "create", "most": 0}),
        json!({"code": code, "op": "create", "most": 9}),
        json!({"code": code, "op": "join"}),
        json!({"code": code, "op": "resume", "room": "K7M2QD"}),
    ];
    // 比试错的上限（这里是 2 次）多：格式不对不算试错
    for hello in &bad {
        let (mut peer, answer) = service.hello(hello.clone()).await;
        assert_eq!(answer, error("bad_request"), "{hello}");
        peer.closed(4000, "bad_request").await;
    }
    // 第一帧不是文本
    let mut peer = service.connect().await;
    peer.data(*b"hi").await;
    peer.closed(4002, "bad_frame").await;
    // 成员不能发文本；房主的控制帧看不懂、数据帧不到 2 个字节
    let mut host = service.create(&code).await;
    let (mut a, id) = service.join(&code, &mut host).await;
    a.text(json!({"op": "close"})).await;
    a.closed(4002, "bad_frame").await;
    host.left(id).await;
    host.peer.data(*b"x").await;
    host.peer.closed(4002, "bad_frame").await;
    let mut host = service.create(&code).await;
    host.peer.text(json!({"op": "dance"})).await;
    host.peer.closed(4002, "bad_frame").await;
}

/// 答复里的 token
fn token(answer: &Value) -> String {
    answer["token"].as_str().unwrap().into()
}

#[tokio::test]
async fn 成员重连顶掉自己老的连接() {
    let service = Service::start(&["--fail-max", "2"]);
    let host_code = service.add(&[]).await;
    // 码只让连一条，房间也只坐一个
    let code = service.add(&["--max", "1"]).await;
    let hello = json!({"code": host_code, "op": "create", "most": 1});
    let (peer, answer) = service.hello(hello).await;
    let mut host = Host::new(peer, &answer);
    let room = host.room.clone();
    let (mut a, answer) = service.join_ask(&code, &room).await;
    assert_eq!(host.peer.json().await, json!({"ev": "join", "peer": 1}));
    let first = token(&answer);
    // 不带 old、old 不对：照常加入，这里就是名额满了；不算试错（只让 2 次），老的不受影响
    for _ in 0..3 {
        let (_, answer) = service.rejoin_ask(&code, &room, "x").await;
        assert_eq!(answer, error("code_full"));
    }
    assert_eq!(service.join_ask(&code, &room).await.1, error("code_full"));
    host.send(1, b"still").await;
    assert_eq!(a.bytes().await, b"still");
    // 带对的：连得上，是新的号、新的 token；房主先收到 leave 再收到 join
    let (mut b, answer) = service.rejoin_ask(&code, &room, &first).await;
    assert_eq!(answer["peer"], 2, "{answer}");
    let second = token(&answer);
    assert_ne!(first, second);
    a.closed(4013, "replaced").await;
    host.left(1).await;
    assert_eq!(host.peer.json().await, json!({"ev": "join", "peer": 2}));
    host.send(2, b"hi").await;
    assert_eq!(b.bytes().await, b"hi");
    // 用过的 token 作废了，顶不掉现在的
    let (_, answer) = service.rejoin_ask(&code, &room, &first).await;
    assert_eq!(answer, error("code_full"));
    // 码不能用时不动老的
    let (_, answer) = service.rejoin_ask("ABCD-EFGH-JKMN", &room, &second).await;
    assert_eq!(answer, error("bad_code"));
    host.send(2, b"here").await;
    assert_eq!(b.bytes().await, b"here");
}

#[tokio::test]
async fn 带着没用的old照常加入() {
    let service = Service::start(&[]);
    let code = service.add(&[]).await;
    let mut host = service.create(&code).await;
    let (mut a, answer) = service.join_ask(&code, &host.room).await;
    let old = token(&answer);
    host.peer.json().await;
    // 房主回来之后是新的一段，老的 token 作废
    let mut host = service.resume(&code, &host).await;
    a.closed(4012, "host_gone").await;
    let (_b, id) = service.join(&code, &mut host).await;
    let (_c, answer) = service.rejoin_ask(&code, &host.room, &old).await;
    assert_eq!((id, &answer["peer"]), (2, &json!(3)));
    assert_eq!(host.peer.json().await, json!({"ev": "join", "peer": 3}));
    // 房主的 token 不能当成员的用
    let (_d, answer) = service.rejoin_ask(&code, &host.room, &host.token).await;
    assert_eq!(answer["peer"], 4);
    assert_eq!(host.peer.json().await, json!({"ev": "join", "peer": 4}));
    host.peer.silent(50).await;
}

#[tokio::test]
async fn 一边发一边重连_先后不乱() {
    let service = Service::start(&[]);
    let host_code = service.add(&[]).await;
    let code = service.add(&["--max", "1"]).await;
    let mut host = service.create(&host_code).await;
    let (mut a, answer) = service.join_ask(&code, &host.room).await;
    let mut old = token(&answer);
    assert_eq!(host.peer.json().await, json!({"ev": "join", "peer": 1}));
    for id in 1..60u16 {
        let room = host.room.clone();
        let send = async {
            for k in 0..50u8 {
                // 被顶掉之后就发不出去了
                if a.0.send(Message::binary(vec![k])).await.is_err() {
                    break;
                }
            }
        };
        let (_, (peer, answer)) = tokio::join!(send, service.rejoin_ask(&code, &room, &old));
        assert_eq!(answer["ok"], true, "{answer}");
        // 老的号的数据一条不跳，然后 leave，然后才是新的 join
        let mut next = 0u8;
        loop {
            match host.peer.next().await {
                Message::Binary(bytes) => {
                    assert_eq!(bytes[..], [&id.to_be_bytes()[..], &[next]].concat());
                    next += 1;
                }
                Message::Text(text) => {
                    assert_eq!(text.as_str(), format!(r#"{{"ev":"leave","peer":{id}}}"#));
                    break;
                }
                other => panic!("{other:?}"),
            }
        }
        assert_eq!(
            host.peer.json().await,
            json!({"ev": "join", "peer": id + 1})
        );
        (a, old) = (peer, token(&answer));
    }
}

#[tokio::test]
async fn 队列快满时关_前面的照样发完() {
    // 队列 2048 字节，一帧另算 64：900、960 两帧放进去只剩 60，以前关闭帧放不进去，前面的就丢了
    let limits = ["--max-frame-kb", "1", "--queue-kb", "2", "--delay", "300"];
    let service = Service::start(&limits);
    let code = service.add(&[]).await;
    let mut host = service.create(&code).await;
    let (mut a, id) = service.join(&code, &mut host).await;
    let (first, second) = (noise(900, 1), noise(960, 2));
    host.send(id, &first).await;
    host.send(id, &second).await;
    host.peer.text(json!({"op": "kick", "peer": id})).await;
    assert_eq!(a.bytes().await, first);
    assert_eq!(a.bytes().await, second);
    a.closed(4010, "kicked").await;
}

#[tokio::test]
async fn 握手的答复放不进队列就断开() {
    // 握手之前的 pong 晚发、占着队列：10 个 189 字节、1 个 94 字节，2048 里只剩 64，答复放不进去
    let limits = ["--max-frame-kb", "1", "--queue-kb", "2", "--delay", "1000"];
    let service = Service::start(&limits);
    let code = service.add(&[]).await;
    let mut peer = service.connect().await;
    for len in [[125].repeat(10), vec![30]].concat() {
        peer.0
            .send(Message::Ping(noise(len, 3).into()))
            .await
            .unwrap();
    }
    peer.text(json!({"v": 1, "app": APP, "code": code, "op": "create", "most": 2}))
        .await;
    peer.closed(4004, "too_slow").await;
}

// ---------- 体验码 ----------

#[cfg(unix)]
#[tokio::test]
async fn 码的文件读不了_改好权限就重读() {
    use std::os::unix::fs::PermissionsExt;
    let service = Service::start(&[]);
    let code = service.add(&[]).await;
    let path = service.dir.join("codes.json");
    // 换上一个读不了的新文件（内容多一个空格）：照旧用手里的
    let fresh = service.dir.join("fresh");
    fs::write(&fresh, fs::read_to_string(&path).unwrap() + " ").unwrap();
    fs::set_permissions(&fresh, fs::Permissions::from_mode(0o000)).unwrap();
    fs::rename(&fresh, &path).unwrap();
    let until = |want: &'static str, n: usize| {
        let service = &service;
        async move {
            let start = Instant::now();
            while service.log().matches(want).count() < n {
                assert!(start.elapsed() < PATIENCE, "日志里没等到第 {n} 次“{want}”");
                sleep(Duration::from_millis(10)).await;
            }
        }
    };
    until("照旧用手里的", 1).await;
    assert_eq!(
        service.ask(json!({"code": code, "op": "check"})).await["ok"],
        true
    );
    // 只改权限：修改时间、长度、是哪个文件都没变，也要重读
    let before = service.reloads().len();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    until("重读了体验码", before + 1).await;
    // 没读成的那一句只说一次，不是每次看都说
    assert_eq!(service.log().matches("照旧用手里的").count(), 1);
}

#[tokio::test]
async fn 体验码不对() {
    let service = Service::start(&[]);
    for code in ["ABCD-EFGH-JKMN", "", "小明"] {
        let (mut peer, answer) = service.hello(json!({"code": code, "op": "check"})).await;
        assert_eq!(answer, error("bad_code"));
        peer.closed(4000, "bad_code").await;
    }
}

#[tokio::test]
async fn 删掉的码马上断开() {
    let service = Service::start(&[]);
    let host_code = service.add(&["--alias", "房主"]).await;
    let guest_code = service.add(&["--alias", "客人"]).await;
    let mut host = service.create(&host_code).await;
    let (mut a, a_id) = service.join(&guest_code, &mut host).await;
    let (mut b, b_id) = service.join(&host_code, &mut host).await;
    // 删客人的（用别名）：只断他自己的
    assert!(service.code(&["rm", "客人"]).0);
    a.closed(4014, "code_removed").await;
    host.left(a_id).await;
    host.send(b_id, b"ok").await;
    assert_eq!(b.bytes().await, b"ok");
    service.until_check(&guest_code, "bad_code").await;
    // 删房主的（用码）：房间马上没了
    let guest = service.add(&["--alias", "客人"]).await;
    let (mut c, _) = service.join(&guest, &mut host).await;
    assert!(service.code(&["rm", &host_code.to_lowercase()]).0);
    host.peer.closed(4014, "code_removed").await;
    c.closed(4011, "room_closed").await;
    assert_eq!(
        service.join_ask(&guest, &host.room).await.1,
        error("bad_room")
    );
    assert!(!service.code(&["rm", "房主"]).0);
}

#[tokio::test]
async fn 房主不在时删掉它的码() {
    let service = Service::start(&[]);
    let host_code = service.add(&["--alias", "房主"]).await;
    let guest = service.add(&[]).await;
    let mut host = service.create(&host_code).await;
    let (mut a, _) = service.join(&guest, &mut host).await;
    host.peer.vanish();
    a.closed(4012, "host_gone").await;
    assert!(service.code(&["rm", "房主"]).0);
    service.until_check(&host_code, "bad_code").await;
    assert_eq!(
        service.join_ask(&guest, &host.room).await.1,
        error("bad_room")
    );
}

#[tokio::test]
async fn 同时几条的上限() {
    let service = Service::start(&[]);
    let code = service.add(&["--max", "2"]).await;
    let mut host = service.create(&code).await;
    let (a, id) = service.join(&code, &mut host).await;
    // 满了：新的连不上，老的不受影响；check 不占数，照样答
    let (_, answer) = service.join_ask(&code, &host.room).await;
    assert_eq!(answer, error("code_full"));
    let check = service.ask(json!({"code": code, "op": "check"})).await;
    assert_eq!(check["ok"], true);
    assert_eq!(
        check.as_object().unwrap().len(),
        2,
        "check 只答 ok、expires：{check}"
    );
    a.vanish();
    host.left(id).await;
    // check 开着不关也不占数
    let (_open, _) = service.hello(json!({"code": code, "op": "check"})).await;
    service.join(&code, &mut host).await;
}

#[tokio::test]
async fn 码的命令() {
    let service = Service::start(&[]);
    let code = service.add(&["--alias", "小明", "--max", "8"]).await;
    let (good, text) = service.code(&["add", "--days", "1", "--alias", "小明"]);
    assert!(!good && text.contains("已经有了"), "{text}");
    assert!(!service.code(&["add", "--days", "1", "--alias", &code]).0);
    assert!(!service.code(&["add", "--days", "0"]).0);
    let (_, list) = service.code(&["list"]);
    let line = list.lines().find(|l| l.contains("小明")).unwrap();
    assert!(
        line.contains(&code) && line.contains('8') && line.contains("还有 30 天"),
        "{line}"
    );
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let meta = fs::metadata(service.dir.join("codes.json")).unwrap();
        assert_eq!(meta.permissions().mode() & 0o777, 0o600);
    }
    // 几个命令同时跑，一个都不丢
    std::thread::scope(|scope| {
        for _ in 0..8 {
            scope.spawn(|| assert!(service.code(&["add", "--days", "1"]).0));
        }
    });
    assert_eq!(service.code(&["list"]).1.lines().count(), 1 + 9);
    // 日志里没有完整的码：有别名写别名，没有写前 4 位
    let plain = service.add(&[]).await;
    service.create(&code).await;
    service.create(&plain).await;
    let log = service.log();
    assert!(log.contains("小明") && log.contains(&plain[..4]), "{log}");
    assert!(!log.contains(&code) && !log.contains(&plain), "{log}");
}

#[tokio::test]
async fn 码过期了_再改期限() {
    let service = Service::start(&[]);
    let code = service.add(&["--alias", "小明"]).await;
    let mut host = service.create(&code).await;
    let (mut a, id) = service.join(&code, &mut host).await;
    let path = service.dir.join("codes.json");
    let mut book: Value = serde_json::from_str(&fs::read_to_string(&path).unwrap()).unwrap();
    book["codes"][0]["expires"] = json!(1_000_000_000);
    fs::write(&path, book.to_string()).unwrap();
    service.until_check(&code, "expired").await;
    // 正连着的到期了接着打，新的连不上
    assert_eq!(
        service.join_ask(&code, &host.room).await.1,
        error("expired")
    );
    host.send(id, b"go on").await;
    assert_eq!(a.bytes().await, b"go on");
    assert!(service.code(&["list"]).1.contains("过期了"));
    // 从现在起算，不是接着原来的
    let text = service.change(&["set", "小明", "--days", "3"]).await;
    assert!(text.contains(&code) && text.contains("还有 3 天"), "{text}");
    let answer = service.ask(json!({"code": code, "op": "check"})).await;
    assert_eq!(answer["ok"], true);
    let left =
        answer["expires"].as_u64().unwrap() - std::time::UNIX_EPOCH.elapsed().unwrap().as_secs();
    assert!((3 * 86400 - 60..=3 * 86400).contains(&left), "{left}");
    // 正连着的一直没断
    host.send(id, b"ok").await;
    assert_eq!(a.bytes().await, b"ok");
    service.join(&code, &mut host).await;
}

#[tokio::test]
async fn 改码的上限() {
    let service = Service::start(&[]);
    let code = service.add(&[]).await;
    let mut host = service.create(&code).await;
    let (mut a, a_id) = service.join(&code, &mut host).await;
    let (mut b, b_id) = service.join(&code, &mut host).await;
    // 调到比正连着的还小：一条都不断，新的连不上
    let text = service.change(&["set", &code, "--max", "1"]).await;
    assert!(!text.contains("不限"), "{text}");
    assert_eq!(
        service.join_ask(&code, &host.room).await.1,
        error("code_full")
    );
    host.peer.silent(100).await;
    for (peer, id) in [(&mut a, a_id), (&mut b, b_id)] {
        host.send(id, b"ok").await;
        assert_eq!(peer.bytes().await, b"ok");
    }
    // 走了一个还是满的：正连着的照样算数
    b.vanish();
    host.left(b_id).await;
    assert_eq!(
        service.join_ask(&code, &host.room).await.1,
        error("code_full")
    );
    // 0 是改回不限
    let text = service.change(&["set", &code, "--max", "0"]).await;
    assert!(text.contains("不限"), "{text}");
    let _c = service.join(&code, &mut host).await;
    // 改过之后再删，早就连着的也照样断开
    service.change(&["rm", &code]).await;
    host.peer.closed(4014, "code_removed").await;
}

#[tokio::test]
async fn 改码的别名() {
    let service = Service::start(&[]);
    let code = service.add(&["--alias", "小明"]).await;
    service.add(&["--alias", "小红"]).await;
    let bare = code.replace('-', "").to_lowercase();
    for (args, why) in [
        (&["set", "小明", "--alias", "小红"][..], "已经有了"),
        (&["set", "小明", "--alias", " "], "不能是空的"),
        (&["set", "小明", "--alias", &bare], "体验码的样子"),
        (&["set", "小刚", "--days", "3"], "没有这个码"),
        (&["set", "小明", "--days", "0"], "--days"),
        (&["set", "小明"], "--days"),
    ] {
        let (good, text) = service.code(args);
        assert!(!good && text.contains(why), "{args:?}：{text}");
    }
    // 几项一起改；给码也行；别名和自己现在的一样不算重复
    let args = ["set", &bare, "--alias", "小刚", "--max", "5", "--days", "7"];
    let text = service.change(&args).await;
    let row: Vec<&str> = text.lines().nth(1).unwrap().split('\t').collect();
    assert_eq!(
        (row[0], row[1], row[4], row[5]),
        (&*code, "5", "还有 7 天", "小刚")
    );
    service.change(&["set", "小刚", "--alias", "小刚"]).await;
    assert!(!service.code(&["rm", "小明"]).0);
    // 日志跟着写新的别名
    assert!(!service.log().contains("小刚"));
    service.create(&code).await;
    assert!(service.log().contains("小刚"));
}

#[tokio::test]
async fn 列出的时间用本机的时区() {
    let service = Service::start(&[]);
    let code = service.add(&[]).await;
    let path = service.dir.join("codes.json");
    let book = json!({"codes": [{"code": code, "created": 951_782_400, "expires": 1_798_675_200}]});
    fs::write(&path, book.to_string()).unwrap();
    for (zone, name, created, expires) in [
        (
            "Asia/Shanghai",
            "UTC+8",
            "2000-02-29 08:00",
            "2026-12-31 08:00",
        ),
        (
            "Asia/Kolkata",
            "UTC+5:30",
            "2000-02-29 05:30",
            "2026-12-31 05:30",
        ),
        ("UTC", "UTC", "2000-02-29 00:00", "2026-12-31 00:00"),
    ] {
        let out = Command::new(BIN)
            .args(["code", "list", "--data"])
            .arg(&service.dir)
            .env("TZ", zone)
            .output()
            .unwrap();
        let text = String::from_utf8(out.stdout).unwrap();
        for want in [&format!("建的时间（{name}）"), created, expires] {
            assert!(text.contains(want), "{zone} 里没有 {want}：{text}");
        }
    }
}

// ---------- 限制 ----------

#[tokio::test]
async fn 一帧太大() {
    let service = Service::start(&["--max-frame-kb", "4"]);
    let code = service.add(&[]).await;
    let mut host = service.create(&code).await;
    let (mut a, id) = service.join(&code, &mut host).await;
    a.data(noise(4096, 1)).await;
    assert_eq!(host.got().await.1.len(), 4096);
    a.data(noise(4097, 1)).await;
    a.closed(1009, "too_big").await;
    host.left(id).await;
}

#[tokio::test]
async fn 流量超了() {
    let args = [
        "--max-frame-kb",
        "16",
        "--rate-kb",
        "16",
        "--burst-kb",
        "64",
    ];
    let service = Service::start(&args);
    let code = service.add(&[]).await;
    let mut host = service.create(&code).await;
    let (mut a, id) = service.join(&code, &mut host).await;
    // 攒着的 64 KB 之内没事
    for _ in 0..5 {
        a.data(noise(10_000, 1)).await;
        host.got().await;
    }
    for _ in 0..5 {
        a.data(noise(10_000, 1)).await;
    }
    a.closed(4003, "too_fast").await;
    loop {
        if let Message::Text(text) = host.peer.next().await {
            assert_eq!(text.as_str(), format!(r#"{{"ev":"leave","peer":{id}}}"#));
            break;
        }
    }
}

#[tokio::test]
async fn 队列默认攒多少() {
    // 用 --delay 让发的都留在队列里，和系统的缓冲区无关：默认 1536 KB
    let args = [
        "--delay",
        "1000",
        "--rate-kb",
        "1000000",
        "--burst-kb",
        "1000000",
    ];
    let service = Service::start(&args);
    let code = service.add(&[]).await;
    let mut host = service.create(&code).await;
    let (mut a, id) = service.join(&code, &mut host).await;
    let block = noise(100 * 1024, 1);
    for _ in 0..15 {
        host.send(id, &block).await;
    }
    for _ in 0..15 {
        assert!(a.bytes().await == block);
    }
    for _ in 0..16 {
        host.send(id, &block).await;
    }
    a.closed(4004, "too_slow").await;
    host.left(id).await;
}

#[tokio::test]
async fn 收得太慢() {
    let args = ["--rate-kb", "1000000", "--burst-kb", "1000000"];
    let service = Service::start(&args);
    let code = service.add(&[]).await;
    let mut host = service.create(&code).await;
    let (_a, a_id) = service.join(&code, &mut host).await;
    let (mut b, b_id) = service.join(&code, &mut host).await;
    // a 一直不收：系统的缓冲区满了、队列也满了就断开它，不影响 b
    let block = noise(60_000, 1);
    for _ in 0..1000 {
        host.send(a_id, &block).await;
    }
    host.left(a_id).await;
    host.send(b_id, b"ok").await;
    assert_eq!(b.bytes().await, b"ok");
}

#[tokio::test]
async fn 握手超时() {
    let service = Service::start(&["--handshake-secs", "0.3"]);
    let start = Instant::now();
    let mut peer = service.connect().await;
    peer.closed(4001, "handshake_timeout").await;
    assert!(start.elapsed() >= Duration::from_millis(250));
    // 连 WebSocket 的升级都不发的，直接断
    let raw = TcpStream::connect(&service.address).await.unwrap();
    timeout(PATIENCE, raw.readable()).await.unwrap().unwrap();
    assert_eq!(raw.try_read(&mut [0; 8]).unwrap(), 0);
}

#[tokio::test]
async fn 试错太多答忙() {
    // 次数用默认的：10 次
    let service = Service::start(&["--fail-block-secs", "1"]);
    let code = service.add(&["--max", "1"]).await;
    let bad_code = json!({"code": "ABCD-EFGH-JKMN", "op": "check"});
    let bad_room = json!({"code": code, "op": "join", "room": "ABCDEF"});
    for hello in [&bad_code, &bad_room].repeat(5) {
        assert_ne!(service.ask(hello.clone()).await, error("busy"));
    }
    // 对的码也不行，过一会儿就好
    let good = json!({"code": code, "op": "check"});
    assert_eq!(service.ask(good.clone()).await, error("busy"));
    sleep(Duration::from_millis(1100)).await;
    assert_eq!(service.ask(good).await["ok"], true);
}

#[tokio::test]
async fn 房间满() {
    let service = Service::start(&[]);
    let code = service.add(&[]).await;
    let hello = json!({"code": code, "op": "create", "most": 1});
    let (peer, answer) = service.hello(hello).await;
    let mut host = Host::new(peer, &answer);
    let (a, id) = service.join(&code, &mut host).await;
    assert_eq!(service.join_ask(&code, &host.room).await.1, error("full"));
    a.vanish();
    host.left(id).await;
    service.join(&code, &mut host).await;
}

#[tokio::test]
async fn 总连接数和一个地址的连接数满() {
    for limit in ["--max-conns", "--max-per-ip"] {
        let service = Service::start(&[limit, "2"]);
        let code = service.add(&[]).await;
        let mut host = service.create(&code).await;
        let (a, id) = service.join(&code, &mut host).await;
        let (mut peer, answer) = service.join_ask(&code, &host.room).await;
        assert_eq!(answer, error("full"), "{limit}");
        peer.closed(4000, "full").await;
        a.vanish();
        host.left(id).await;
        // 位置在断干净之后才让出来，比 leave 晚一点点
        sleep(Duration::from_millis(200)).await;
        service.join(&code, &mut host).await;
    }
}

#[tokio::test]
async fn 心跳() {
    let service = Service::start(&["--ping-secs", "0.2", "--dead-secs", "0.8"]);
    let code = service.add(&[]).await;
    let mut host = service.create(&code).await;
    // 一直不读，也就不会回 pong
    let (_dead, dead_id) = service.join(&code, &mut host).await;
    let (mut alive, alive_id) = service.join(&code, &mut host).await;
    let start = Instant::now();
    // 房主在收（会回 pong），成员 alive 也在收：都不断
    let watch = async {
        host.left(dead_id).await;
        assert!(start.elapsed() >= Duration::from_millis(600));
        host.peer.silent(1500).await;
    };
    tokio::join!(alive.silent(2000), watch);
    host.send(alive_id, b"ok").await;
    assert_eq!(alive.bytes().await, b"ok");
}

// ---------- 调试 ----------

#[tokio::test]
async fn 延迟() {
    let service = Service::start(&["--delay", "200"]);
    let code = service.add(&[]).await;
    let mut host = service.create(&code).await;
    let (mut a, id) = service.join(&code, &mut host).await;
    let wait = Duration::from_millis(195);
    let start = Instant::now();
    for k in 0..20u8 {
        a.data([k]).await;
    }
    for k in 0..20u8 {
        assert_eq!(host.got().await, (id, vec![k]));
        assert!(start.elapsed() >= wait);
    }
    // 是每一帧晚这么久，不是一帧一帧排着各等一次
    assert!(start.elapsed() < Duration::from_millis(1000));
    let start = Instant::now();
    host.send(id, b"hi").await;
    a.bytes().await;
    assert!(start.elapsed() >= wait);
}
