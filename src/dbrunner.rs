use std::{os::unix::fs::MetadataExt, sync::mpsc::{channel, Receiver, Sender}, time::{Duration, SystemTime}};

use log::info;
use rusqlite::Connection;

use crate::schema::SqliteManager;

pub struct DbAttrs {
    pub atime: SystemTime,
    pub mtime: SystemTime,
    pub ctime: SystemTime,
    pub crtime: SystemTime
}

fn process_msg(sqlite: &mut SqliteManager, msg: DbRunnerMsg) {
    match msg {
        DbRunnerMsg::GetTables(MsgArg{inp: _inp, tx}) => {
            let tables = sqlite.tables();
            tx.send(tables).unwrap();
        }
        DbRunnerMsg::GetSchema(MsgArg{inp: _inp, tx}) => {
            let schema = sqlite.schema();
            tx.send(schema).unwrap()
        }
        DbRunnerMsg::GetTableSize(MsgArg{inp: table, tx}) => {
            let table_size = sqlite.table_size(&table);
            tx.send(table_size).unwrap()
        },
        DbRunnerMsg::ReadTable(MsgArg{inp: (table, offset, size), tx}) => {
            let res = sqlite.read_offset(&table, offset, size);
            tx.send(res).unwrap()
        }
    }
}

fn launch_sqlite(conn: Connection, rx: Receiver<DbRunnerMsg>) {
    let mut sqlite = SqliteManager::new(&conn).expect("Unable to load prepared queries");
    loop {
        match rx.recv() {
            Ok(m) => process_msg(&mut sqlite, m),
            Err(e) => {
                info!("Channel shut down with error: {}", e);
                break
            }
        };
    }
}

struct MsgArg<I, O> {
    inp: I,
    tx: Sender<rusqlite::Result<O>>
}

impl<I, O> MsgArg<I, O> {
    fn new(inp: I) -> (Self, Receiver<rusqlite::Result<O>>) {
        let (tx, rx) = std::sync::mpsc::channel::<rusqlite::Result<O>>();
        let msg = Self{inp, tx};
        (msg, rx)
    }
}

enum DbRunnerMsg {
    GetTables(MsgArg<(), Vec<String>>),
    GetSchema(MsgArg<(), String>),
    GetTableSize(MsgArg<String, usize>),
    ReadTable(MsgArg<(String, usize, usize), Vec<u8>>)
}

pub struct Sqlite {
    tx: Sender<DbRunnerMsg>,
    path: Option<String>
}

impl Sqlite {
    pub fn launch(conn: Connection) -> Self {
        let path = conn.path().map(|p| p.to_owned());
        let (tx, rx) = channel();
        std::thread::spawn(move|| {
            launch_sqlite(conn, rx);
        });
        Self{tx, path}
    }

    pub fn path(&self) -> Option<&str> {
        self.path.as_deref()
    }

    pub fn db_attrs(&self) -> Result<DbAttrs, std::io::Error> {
        let res = match self.path() {
            Some(p) => {
                let md = std::fs::metadata(p)?;
                let crtime = md.created()?;
                DbAttrs{
                    atime: SystemTime::UNIX_EPOCH + Duration::from_secs(md.atime() as u64),
                    mtime: SystemTime::UNIX_EPOCH + Duration::from_secs(md.mtime() as u64),
                    ctime: SystemTime::UNIX_EPOCH + Duration::from_secs(md.ctime() as u64),
                    crtime
                }
            }
            None => {
                let now = SystemTime::now();
                DbAttrs {
                    atime: now,
                    mtime: now,
                    ctime: now,
                    crtime: now
                }
            }
        };
        Ok(res)
    }

    pub fn tables(&self) -> rusqlite::Result<Vec<String>> {
        let (msg, rx) = MsgArg::new(());
        self.tx.send(DbRunnerMsg::GetTables(msg)).unwrap();
        rx.recv().unwrap()
    }

    pub fn schema(&self) -> rusqlite::Result<String> {
        let (msg, rx) = MsgArg::new(());
        self.tx.send(DbRunnerMsg::GetSchema(msg)).unwrap();
        rx.recv().unwrap()
    }

    pub fn table_size(&self, table: &str) -> rusqlite::Result<usize> {
        let (msg, rx) = MsgArg::new(table.to_owned());
        self.tx.send(DbRunnerMsg::GetTableSize(msg)).unwrap();
        rx.recv().unwrap()
    }

    pub fn read_table(&self, table: &str, offset: usize, size: usize) -> rusqlite::Result<Vec<u8>> {
        let (msg, rx) = MsgArg::new((table.to_owned(), offset, size));
        self.tx.send(DbRunnerMsg::ReadTable(msg)).unwrap();
        rx.recv().unwrap()
    }
}