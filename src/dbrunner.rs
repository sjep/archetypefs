use std::{os::unix::fs::MetadataExt, sync::mpsc::{channel, Receiver, Sender}, time::{Duration, SystemTime}};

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
        DbRunnerMsg::GetTables(tx) => {
            let tables = sqlite.tables();
            tx.send(tables).unwrap();
        }
        DbRunnerMsg::GetSchema(tx) => {
            let schema = sqlite.schema();
            tx.send(schema).unwrap()
        }
    }
}

fn launch_sqlite(conn: Connection, rx: Receiver<DbRunnerMsg>) {
    let mut sqlite = SqliteManager::new(&conn).expect("Unable to load prepared queries");
    loop {
        match rx.recv() {
            Ok(m) => process_msg(&mut sqlite, m),
            Err(e) => panic!("Channel shut down with error: {}", e)
        };
    }
}

enum DbRunnerMsg {
    GetTables(Sender<rusqlite::Result<Vec<String>>>),
    GetSchema(Sender<rusqlite::Result<String>>)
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
        let (tx, rx) = std::sync::mpsc::channel();
        self.tx.send(DbRunnerMsg::GetTables(tx)).unwrap();
        rx.recv().unwrap()
    }

    pub fn schema(&self) -> rusqlite::Result<String> {
        let (tx, rx) = std::sync::mpsc::channel();
        self.tx.send(DbRunnerMsg::GetSchema(tx)).unwrap();
        rx.recv().unwrap()
    }
}