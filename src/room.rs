//! 房间：房间码、成员的表、房主断了之后留一会儿。
//!
//! 房间的总表（Rooms）只在建房、加入、断开时用，一把锁。转发只碰 Session：房主这一次连着时的成员表。
//! 成员那头一直拿着房主的 Link，转发时什么都不用查；房主那头拿着成员表的快照，表变了（version）才换一份。

use std::collections::HashMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use crate::codes::{ROOM_LEN, random};
use crate::link::{Body, CODE_REMOVED, HOST_GONE, Link, REPLACED, ROOM_CLOSED, Reason};

/// 成员的号 → 连接，按号排着（号只会越来越大）
type Members = Vec<(u16, Arc<Link>)>;

/// 房主连着的一段时间。房主断了、回来了是另一个，所以老的房主不会碰到新的成员
pub struct Session {
    pub host: Arc<Link>,
    version: AtomicU64,
    members: Mutex<Arc<Members>>,
}

impl Session {
    fn new(host: Arc<Link>) -> Arc<Self> {
        Arc::new(Self {
            host,
            version: AtomicU64::new(0),
            members: Mutex::default(),
        })
    }

    fn edit(&self, change: impl FnOnce(&mut Members)) -> Arc<Members> {
        let mut members = self.members.lock().unwrap();
        let old = members.clone();
        change(Arc::make_mut(&mut members));
        self.version.fetch_add(1, Ordering::Release);
        old
    }

    fn count(&self) -> usize {
        self.members.lock().unwrap().len()
    }

    /// 拿走一个成员
    pub fn remove(&self, peer: u16) -> Option<Arc<Link>> {
        let old = self.edit(|members| members.retain(|(p, _)| *p != peer));
        find(&old, peer).cloned()
    }

    /// 所有成员都断开
    fn end(&self, why: Reason) {
        for (_, link) in self.edit(Vec::clear).iter() {
            link.close(why);
        }
    }
}

fn find(members: &Members, peer: u16) -> Option<&Arc<Link>> {
    let k = members.binary_search_by_key(&peer, |(p, _)| *p).ok()?;
    Some(&members[k].1)
}

/// 房主转发时用的成员表的快照
pub struct Roster {
    session: Arc<Session>,
    version: u64,
    members: Arc<Members>,
}

impl Roster {
    pub fn new(session: Arc<Session>) -> Self {
        Self {
            session,
            // 和 Session 的对不上，第一次用时就会取
            version: u64::MAX,
            members: Arc::default(),
        }
    }

    pub fn get(&mut self, peer: u16) -> Option<&Arc<Link>> {
        let version = self.session.version.load(Ordering::Acquire);
        if version != self.version {
            self.version = version;
            self.members = self.session.members.lock().unwrap().clone();
        }
        find(&self.members, peer)
    }
}

struct Room {
    app: String,
    most: usize,
    token: String,
    /// 房主用的体验码（去掉横线的）
    code: String,
    next_peer: u16,
    /// 房主连着；没有就是断了，在等它回来
    session: Option<Arc<Session>>,
    /// 第几次断的，过了时候核对还是不是那一次
    absence: u64,
}

/// 房主进了房间
pub struct Hosting {
    pub room: String,
    pub token: String,
    pub session: Arc<Session>,
}

#[derive(Default)]
struct Table {
    rooms: HashMap<String, Room>,
    absences: u64,
}

pub struct Rooms {
    hold: Duration,
    table: Mutex<Table>,
}

impl Rooms {
    pub fn new(hold: Duration) -> Self {
        Self {
            hold,
            table: Mutex::default(),
        }
    }

    /// 建房。答复在锁里放进队列：房主收到的第一样东西一定是它，不会是谁加入了
    pub fn create(
        &self,
        app: &str,
        most: u16,
        code: &str,
        host: &Arc<Link>,
        answer: impl FnOnce(&Hosting) -> String,
    ) -> Hosting {
        let mut table = self.table.lock().unwrap();
        let name = loop {
            let name = random(ROOM_LEN);
            if !table.rooms.contains_key(&name) {
                break name;
            }
        };
        let session = Session::new(host.clone());
        let room = Room {
            app: app.into(),
            most: most.into(),
            token: random(32),
            code: code.into(),
            next_peer: 1,
            session: Some(session.clone()),
            absence: 0,
        };
        let token = room.token.clone();
        table.rooms.insert(name.clone(), room);
        let hosting = Hosting {
            room: name,
            token,
            session,
        };
        host.answer(answer(&hosting));
        hosting
    }

    /// 有没有这个房间；给了 token 时（房主回来）还要对得上，返回现在连着的房主
    pub fn look(
        &self,
        name: &str,
        app: &str,
        token: Option<&str>,
    ) -> Result<Option<Arc<Link>>, &'static str> {
        let table = self.table.lock().unwrap();
        let room = table.rooms.get(name).filter(|room| room.app == app);
        let room = room.ok_or("bad_room")?;
        if token.is_some_and(|token| token != room.token) {
            return Err("bad_room");
        }
        Ok(room.session.as_ref().map(|s| s.host.clone()))
    }

    /// 加入。先放答复、再进成员表、再告诉房主，所以两头收到的第一样东西都是对的
    pub fn join(
        &self,
        name: &str,
        member: &Arc<Link>,
        answer: impl FnOnce(u16) -> String,
    ) -> Result<(Arc<Session>, u16), &'static str> {
        let mut table = self.table.lock().unwrap();
        let room = table.rooms.get_mut(name).ok_or("bad_room")?;
        let session = room.session.clone().ok_or("no_host")?;
        // 号用完了（65535 个）也当作满了
        if session.count() >= room.most || room.next_peer == u16::MAX {
            return Err("full");
        }
        let peer = room.next_peer;
        room.next_peer += 1;
        member.answer(answer(peer));
        session.edit(|members| members.push((peer, member.clone())));
        session.host.send(event("join", peer));
        Ok((session, peer))
    }

    /// 房主回来了，老的连接还在就顶掉；token 在 look 里核对过
    pub fn resume(
        &self,
        name: &str,
        code: &str,
        host: &Arc<Link>,
        answer: impl FnOnce(&Hosting) -> String,
    ) -> Result<Hosting, &'static str> {
        let mut table = self.table.lock().unwrap();
        let room = table.rooms.get_mut(name).ok_or("bad_room")?;
        let session = Session::new(host.clone());
        if let Some(old) = room.session.replace(session.clone()) {
            old.host.abort(REPLACED);
            old.end(HOST_GONE);
        }
        room.code = code.into();
        let hosting = Hosting {
            room: name.into(),
            token: room.token.clone(),
            session,
        };
        host.answer(answer(&hosting));
        Ok(hosting)
    }

    /// 房主关了房间
    pub fn close(&self, hosting: &Hosting) {
        let mut table = self.table.lock().unwrap();
        if current(&table, hosting) {
            table.rooms.remove(&hosting.room);
        }
        hosting.session.end(ROOM_CLOSED);
    }

    /// 房主的连接断了：成员都断开，房间码留一会儿；是因为码被删了就不留
    pub fn host_gone(self: &Arc<Self>, hosting: &Hosting) {
        let mut table = self.table.lock().unwrap();
        if !current(&table, hosting) {
            return;
        }
        if hosting.session.host.ended() == Some(CODE_REMOVED) {
            table.rooms.remove(&hosting.room);
            hosting.session.end(ROOM_CLOSED);
            return;
        }
        hosting.session.end(HOST_GONE);
        eprintln!("房间 {}：房主断了", hosting.room);
        table.absences += 1;
        let absence = table.absences;
        if let Some(room) = table.rooms.get_mut(&hosting.room) {
            room.session = None;
            room.absence = absence;
        }
        let (rooms, name) = (self.clone(), hosting.room.clone());
        tokio::spawn(async move {
            tokio::time::sleep(rooms.hold).await;
            let mut table = rooms.table.lock().unwrap();
            let room = table.rooms.get(&name);
            if room.is_some_and(|r| r.session.is_none() && r.absence == absence) {
                table.rooms.remove(&name);
                eprintln!("房间 {name} 没了：房主没有回来");
            }
        });
    }

    /// 这些码被删了：它们开的房间都没了
    pub fn drop_codes(&self, codes: &[String]) {
        if codes.is_empty() {
            return;
        }
        self.table.lock().unwrap().rooms.retain(|_, room| {
            let gone = codes.contains(&room.code);
            if let (true, Some(session)) = (gone, &room.session) {
                session.end(ROOM_CLOSED);
            }
            !gone
        });
    }
}

/// 这个房主还是房间现在的房主
fn current(table: &Table, hosting: &Hosting) -> bool {
    let session = table
        .rooms
        .get(&hosting.room)
        .and_then(|r| r.session.as_ref());
    session.is_some_and(|session| Arc::ptr_eq(session, &hosting.session))
}

/// 告诉房主的事
pub fn event(what: &str, peer: u16) -> Body {
    Body::Text(format!(r#"{{"ev":"{what}","peer":{peer}}}"#).into())
}
