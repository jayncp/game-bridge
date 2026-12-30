//! 体验码：数据目录里的 codes.json（命令直接改它），和服务手里的那一份（谁正连着、几条）。

use std::collections::HashMap;
use std::error::Error;
use std::fmt::Write as _;
use std::fs::{self, File, OpenOptions};
use std::io::{ErrorKind, Write as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};

use crate::link::{CODE_REMOVED, Link};

/// 数字和大写字母里去掉容易看错的 0、O、1、I、L，一共 31 个
const LETTERS: &[u8] = b"23456789ABCDEFGHJKMNPQRSTUVWXYZ";
const CODE_LEN: usize = 12;
pub const ROOM_LEN: usize = 6;

const DAY: u64 = 24 * 60 * 60;

/// 文件里的一个体验码
#[derive(Clone, Serialize, Deserialize)]
pub struct Code {
    /// XXXX-XXXX-XXXX
    pub code: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,
    /// 同时最多几条连接，没有是不限
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<u32>,
    /// 建的时间、到期的时间（Unix 秒）
    pub created: u64,
    pub expires: u64,
}

impl Code {
    /// 日志里的写法：别名，没有就是码的前 4 位
    pub fn label(&self) -> String {
        match &self.alias {
            Some(alias) => alias.clone(),
            None => format!("{}…", self.code.chars().take(4).collect::<String>()),
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
struct Book {
    codes: Vec<Code>,
}

pub fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |since| since.as_secs())
}

/// 随机的 n 个字符
pub fn random(n: usize) -> String {
    let mut out = String::with_capacity(n);
    while out.len() < n {
        let mut bytes = [0u8; 32];
        getrandom::fill(&mut bytes).expect("系统的随机数用不了");
        // 只要 31 的整数倍以内的，每个字符一样多
        let fair = bytes.iter().filter(|b| **b < 248);
        out.extend(
            fair.take(n - out.len())
                .map(|b| char::from(LETTERS[usize::from(*b) % LETTERS.len()])),
        );
    }
    out
}

/// 人输入的码：不分大小写，横线和空白可有可无。不是 len 个能用的字符时没有
pub fn normalize(text: &str, len: usize) -> Option<String> {
    let out: String = text
        .chars()
        .filter(|c| *c != '-' && !c.is_whitespace())
        .map(|c| c.to_ascii_uppercase())
        .collect();
    let good = out.len() == len && out.bytes().all(|b| LETTERS.contains(&b));
    good.then_some(out)
}

// ---------- 文件 ----------

fn path(dir: &Path) -> PathBuf {
    dir.join("codes.json")
}

/// 文件还没有时是空的
fn load(dir: &Path) -> Result<Book, Box<dyn Error>> {
    let path = path(dir);
    let text = match fs::read_to_string(&path) {
        Ok(text) => text,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Book::default()),
        Err(error) => return Err(format!("读不了 {}：{error}", path.display()).into()),
    };
    serde_json::from_str(&text).map_err(|e| format!("{} 的格式不对：{e}", path.display()).into())
}

/// 只有自己能读写的文件
fn private(path: &Path) -> std::io::Result<File> {
    let mut options = OpenOptions::new();
    options.write(true).create(true).truncate(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    options.open(path)
}

/// 读出来、改、写回去。两个命令同时跑时排队；先写临时文件再换名，服务不会读到写了一半的
fn change<T>(
    dir: &Path,
    edit: impl FnOnce(&mut Book) -> Result<T, Box<dyn Error>>,
) -> Result<T, Box<dyn Error>> {
    fs::create_dir_all(dir).map_err(|e| format!("建不了数据目录 {}：{e}", dir.display()))?;
    let lock = private(&dir.join("codes.lock"))
        .map_err(|e| format!("写不了数据目录 {}：{e}", dir.display()))?;
    lock.lock()?;
    let mut book = load(dir)?;
    let out = edit(&mut book)?;
    let fresh = dir.join("codes.json.tmp");
    let mut file = private(&fresh)?;
    file.write_all(serde_json::to_string_pretty(&book)?.as_bytes())?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    fs::rename(&fresh, path(dir))?;
    Ok(out)
}

pub fn add(
    dir: &Path,
    days: u32,
    alias: Option<String>,
    max: Option<u32>,
) -> Result<Code, Box<dyn Error>> {
    let alias = alias.map(|a| a.trim().to_string());
    if let Some(alias) = &alias {
        if alias.is_empty() || alias.chars().any(char::is_control) {
            return Err("别名不能是空的，不能有换行这类字符".into());
        }
        if normalize(alias, CODE_LEN).is_some() {
            return Err("别名不能写成体验码的样子".into());
        }
    }
    change(dir, |book| {
        if alias.is_some() && book.codes.iter().any(|c| c.alias == alias) {
            return Err("这个别名已经有了".into());
        }
        let raw = random(CODE_LEN);
        let created = now();
        let code = Code {
            code: format!("{}-{}-{}", &raw[..4], &raw[4..8], &raw[8..]),
            alias,
            max,
            created,
            expires: created + u64::from(days) * DAY,
        };
        book.codes.push(code.clone());
        Ok(code)
    })
}

/// 给码或者别名
pub fn remove(dir: &Path, which: &str) -> Result<Code, Box<dyn Error>> {
    let which = which.trim();
    let key = normalize(which, CODE_LEN);
    change(dir, |book| {
        let found = book.codes.iter().position(|c| {
            c.alias.as_deref() == Some(which)
                || key.is_some() && normalize(&c.code, CODE_LEN) == key
        });
        match found {
            Some(k) => Ok(book.codes.remove(k)),
            None => Err("没有这个码或者别名".into()),
        }
    })
}

pub fn list(dir: &Path) -> Result<String, Box<dyn Error>> {
    let book = load(dir)?;
    if book.codes.is_empty() {
        return Ok("还没有体验码\n".into());
    }
    let now = now();
    let mut out = String::from("码\t同时几条\t建的时间（UTC）\t到期（UTC）\t状态\t别名\n");
    for c in &book.codes {
        let state = if now >= c.expires {
            "过期了".into()
        } else {
            format!("还有 {} 天", (c.expires - now).div_ceil(DAY))
        };
        writeln!(
            out,
            "{}\t{}\t{}\t{}\t{state}\t{}",
            c.code,
            c.max.map_or("不限".into(), |n| n.to_string()),
            date(c.created),
            date(c.expires),
            c.alias.as_deref().unwrap_or("-"),
        )?;
    }
    Ok(out)
}

/// Unix 秒写成"年-月-日 时:分"（UTC）；算法是 Howard Hinnant 的 civil_from_days
fn date(secs: u64) -> String {
    let z = secs / DAY + 719_468;
    let era = z / 146_097;
    let doe = z % 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + u64::from(month <= 2);
    let (hour, minute) = (secs % DAY / 3600, secs % 3600 / 60);
    format!("{year}-{month:02}-{day:02} {hour:02}:{minute:02}")
}

// ---------- 服务手里的 ----------

struct Entry {
    info: Code,
    /// 正用着它的连接
    live: Vec<Arc<Link>>,
}

/// 键是去掉横线的码
type Table = HashMap<String, Entry>;

/// 文件的修改时间和长度，用来看变没变
type Stamp = Option<(SystemTime, u64)>;

pub struct CodeBook {
    dir: PathBuf,
    stamp: Mutex<Stamp>,
    table: Mutex<Table>,
}

impl CodeBook {
    pub fn open(dir: &Path) -> Result<Self, Box<dyn Error>> {
        let book = Self {
            dir: dir.to_path_buf(),
            stamp: Mutex::new(stamp(dir)),
            table: Mutex::default(),
        };
        book.replace(load(dir)?);
        Ok(book)
    }

    pub fn len(&self) -> usize {
        self.table.lock().unwrap().len()
    }

    /// 这个码能不能用，能用就给出（去掉横线的码，文件里的那一项）
    pub fn check(&self, text: &str) -> Result<(String, Code), &'static str> {
        let key = normalize(text, CODE_LEN).ok_or("bad_code")?;
        let table = self.table.lock().unwrap();
        let info = table.get(&key).ok_or("bad_code")?.info.clone();
        if now() >= info.expires {
            return Err("expired");
        }
        Ok((key, info))
    }

    /// 占一个位置。replaced 是房主回来时要顶掉的老连接，它占的那个先让出来
    pub fn enter(
        &self,
        key: &str,
        link: &Arc<Link>,
        replaced: Option<&Arc<Link>>,
    ) -> Result<(), &'static str> {
        let mut table = self.table.lock().unwrap();
        let entry = table.get_mut(key).ok_or("bad_code")?;
        let others = entry
            .live
            .iter()
            .filter(|l| !replaced.is_some_and(|r| Arc::ptr_eq(l, r)))
            .count();
        if entry.info.max.is_some_and(|max| others >= max as usize) {
            return Err("code_full");
        }
        entry.live.push(link.clone());
        Ok(())
    }

    pub fn leave(&self, key: &str, link: &Arc<Link>) {
        if let Some(entry) = self.table.lock().unwrap().get_mut(key) {
            entry.live.retain(|l| !Arc::ptr_eq(l, link));
        }
    }

    /// 文件变了就重读，返回没了的码（用着它们的连接已经断开）。读不了、没有了时照旧用手里的
    pub fn refresh(&self) -> Vec<String> {
        let fresh = stamp(&self.dir);
        {
            let mut old = self.stamp.lock().unwrap();
            if *old == fresh {
                return Vec::new();
            }
            *old = fresh;
        }
        if fresh.is_none() {
            eprintln!("体验码的文件看不到了，照旧用手里的");
            return Vec::new();
        }
        match load(&self.dir) {
            Ok(book) => {
                let gone = self.replace(book);
                eprintln!("重读了体验码：{} 个", self.len());
                gone
            }
            Err(error) => {
                eprintln!("{error}；照旧用手里的");
                Vec::new()
            }
        }
    }

    fn replace(&self, book: Book) -> Vec<String> {
        let mut table = self.table.lock().unwrap();
        let mut old = std::mem::take(&mut *table);
        for info in book.codes {
            let Some(key) = normalize(&info.code, CODE_LEN) else {
                eprintln!("体验码的文件里有一个写得不对，跳过：{}", info.label());
                continue;
            };
            let live = old.remove(&key).map_or(Vec::new(), |entry| entry.live);
            table.insert(key, Entry { info, live });
        }
        for entry in old.values() {
            for link in &entry.live {
                link.abort(CODE_REMOVED);
            }
        }
        old.into_keys().collect()
    }
}

fn stamp(dir: &Path) -> Stamp {
    let meta = fs::metadata(path(dir)).ok()?;
    Some((meta.modified().ok()?, meta.len()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn 输入的码不分大小写_横线可有可无() {
        let want = Some("ABCD2345WXYZ".to_string());
        assert_eq!(normalize("ABCD-2345-WXYZ", 12), want);
        assert_eq!(normalize(" abcd2345wxyz\n", 12), want);
        assert_eq!(normalize("ABCD-2345-WXY", 12), None);
        assert_eq!(normalize("ABCD-2345-WXY0", 12), None);
        assert_eq!(normalize("ABCD-2345-WXé", 12), None);
    }

    #[test]
    fn 随机的字符都在表里() {
        let text = random(1000);
        assert_eq!(text.len(), 1000);
        assert!(text.bytes().all(|b| LETTERS.contains(&b)));
    }

    #[test]
    fn 日期() {
        assert_eq!(date(0), "1970-01-01 00:00");
        assert_eq!(date(951_782_400), "2000-02-29 00:00");
        assert_eq!(date(1_798_675_200), "2026-12-31 00:00");
    }
}
