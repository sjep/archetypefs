use std::{os::unix::fs::MetadataExt, sync::{mpsc::{channel, Receiver, Sender}, Mutex}, time::{Duration, SystemTime}};

use log::info;
use rusqlite::Connection;

use crate::schema::SqliteManager;

#[derive(Debug, Clone)]
pub struct DbAttrs {
    pub atime: SystemTime,
    pub mtime: SystemTime,
    pub ctime: SystemTime,
    pub crtime: SystemTime
}

impl DbAttrs {
    pub fn new(path: &str) -> Result<Self, std::io::Error> {
        let md = std::fs::metadata(path)?;
        let crtime = md.created()?;
        Ok(DbAttrs{
            atime: SystemTime::UNIX_EPOCH + Duration::from_secs(md.atime() as u64),
            mtime: SystemTime::UNIX_EPOCH + Duration::from_secs(md.mtime() as u64),
            ctime: SystemTime::UNIX_EPOCH + Duration::from_secs(md.ctime() as u64),
            crtime
        })
    }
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
        DbRunnerMsg::Reset(MsgArg{inp: _inp, tx}) => {
            sqlite.reset();
            tx.send(Ok(())).unwrap();
        },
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
    ReadTable(MsgArg<(String, usize, usize), Vec<u8>>),
    Reset(MsgArg<(), ()>)
}

pub struct Sqlite {
    tx: Sender<DbRunnerMsg>,
    path: String,
    db_attrs: Mutex<DbAttrs>
}

impl Sqlite {
    pub fn launch(conn: Connection) -> Result<Self, anyhow::Error> {
        let path = conn.path().map(|p| p.to_owned())
            .expect("The sqlite instance cannot be memory-only");
        let attrs = DbAttrs::new(&path)?;

        let (tx, rx) = channel();
        std::thread::spawn(move|| {
            launch_sqlite(conn, rx);
        });
        Ok(Self{tx, path, db_attrs: Mutex::new(attrs)})
    }

    pub fn db_attrs(&self) -> DbAttrs {
        self.db_attrs.lock().unwrap().clone()
    }

    pub fn check_mtime(&self) {
        let newattrs = DbAttrs::new(&self.path)
            .expect("Couldn't collect metadata on db path");
        let mut oldattrs = self.db_attrs.lock().unwrap();
        if newattrs.mtime != oldattrs.mtime {
            let (msg, rx) = MsgArg::new(());
            self.tx.send(DbRunnerMsg::Reset(msg)).unwrap();
            rx.recv().unwrap().unwrap();
        }
        *oldattrs = newattrs
    }

    pub fn tables(&self) -> rusqlite::Result<Vec<String>> {
        self.check_mtime();
        let (msg, rx) = MsgArg::new(());
        self.tx.send(DbRunnerMsg::GetTables(msg)).unwrap();
        rx.recv().unwrap()
    }

    pub fn schema(&self) -> rusqlite::Result<String> {
        self.check_mtime();
        let (msg, rx) = MsgArg::new(());
        self.tx.send(DbRunnerMsg::GetSchema(msg)).unwrap();
        rx.recv().unwrap()
    }

    pub fn table_size(&self, table: &str) -> rusqlite::Result<usize> {
        self.check_mtime();
        let (msg, rx) = MsgArg::new(table.to_owned());
        self.tx.send(DbRunnerMsg::GetTableSize(msg)).unwrap();
        rx.recv().unwrap()
    }

    pub fn read_table(&self, table: &str, offset: usize, size: usize) -> rusqlite::Result<Vec<u8>> {
        self.check_mtime();
        let (msg, rx) = MsgArg::new((table.to_owned(), offset, size));
        self.tx.send(DbRunnerMsg::ReadTable(msg)).unwrap();
        rx.recv().unwrap()
    }
}