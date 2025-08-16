use std::{ffi::OsStr, sync::atomic::{AtomicU64, Ordering}, time::Duration, u64, usize};

use fuser::{FileAttr, FileType, Filesystem, ReplyAttr, ReplyData, ReplyDirectory, ReplyEntry, ReplyOpen, Request, FUSE_ROOT_ID};
use libc::{c_int, EIO, EISDIR, ENOENT, ENOSYS, ENOTDIR};
use log::{debug, error, info};

use crate::{dbrunner::{DbAttrs, Sqlite}};

const BLOCK_SIZE: u32 = 512;
const SCHEMA_INO: u64 = 2;
const SCHEMA_NAME: &'static str = "schema";
const TABLE_DIR_INO: u64 = 3;
const TABLE_DIR_NAME: &'static str = "tables";

trait Contents {
    fn size(&self, sqlmgr: &Sqlite) -> Result<usize, c_int>;
    fn gen_contents(&self, sqlite: &Sqlite, offset: usize, size: usize) -> Result<Vec<u8>, c_int>;
}

struct FileEntry {
    name: String,
    isdir: bool,
    size: AtomicU64,
    contents: Box<dyn Contents>,
    children: Vec<u64>
}

impl FileEntry {
    fn newfile(name: String, contents: Box<dyn Contents>) -> Self  {
        Self {
            name,
            isdir: false,
            size: AtomicU64::new(u64::MAX),
            contents,
            children: vec![]
        }
    }

    fn newdir(name: String, children: Vec<u64>) -> Self  {
        Self {
            name,
            isdir: true,
            size: AtomicU64::new(0),
            contents: Box::new(DirContents{}),
            children
        }
    }
}
 
struct DirContents {}

impl Contents for DirContents {
    fn gen_contents(&self, _sqlite: &Sqlite, _offset: usize, _size: usize) -> Result<Vec<u8>, c_int> {
        Err(EISDIR)
    }
    
    fn size(&self, _sqlmgr: &Sqlite) -> Result<usize, c_int> {
        Ok(0)
    }
}

struct NotImplemented {}

impl Contents for NotImplemented {
    fn gen_contents(&self, _sqlite: &Sqlite, _offset: usize, _size: usize) -> Result<Vec<u8>, c_int> {
        Err(ENOENT)
    }
    
    fn size(&self, _sqlmgr: &Sqlite) -> Result<usize, c_int> {
        Err(ENOENT)
    }
}

struct SchemaContents {}

impl Contents for SchemaContents {
    fn gen_contents(&self, sqlite: &Sqlite, offset: usize, size: usize) -> Result<Vec<u8>, c_int> {
        sqlite.schema()
            .map(|s| {
                let bytes = s.as_bytes();
                if offset > bytes.len() {
                    Vec::new()
                } else if offset + size > bytes.len() {
                    bytes[offset..].to_vec()
                } else {
                    bytes[offset..(offset + size)].to_vec()
                }
            })
            .map_err(|e| {
                error!("Error getting schema: {}", e);
                EIO
            })
    }
    
    fn size(&self, sqlmgr: &Sqlite) -> Result<usize, c_int> {
        info!("Getting size for schema");
        let schema = sqlmgr.schema()
            .map_err(|e| {
                error!("Error getting schema: {}", e);
                EIO
            })?;
        Ok(schema.as_bytes().len())
    }
}

struct TableContents {
    table: String
}

impl Contents for TableContents {
    fn gen_contents(&self, sqlite: &Sqlite, offset: usize, size: usize) -> Result<Vec<u8>, c_int> {
        sqlite.read_table(&self.table, offset, size)
            .map_err(|e| {
                error!("Error reading table: {}", e);
                EIO
            })

    }
    
    fn size(&self, sqlite: &Sqlite) -> Result<usize, c_int> {
        sqlite.table_size(&self.table)
            .map_err(|e| {
                error!("Error getting table size: {}", e);
                EIO
            })
    }
}

impl FileEntry {
    fn kind(&self) -> FileType {
        if self.isdir  {
            FileType::Directory
        } else {
            FileType::RegularFile
        }
    }

    fn get_size(&self, sqlite: &Sqlite) -> Result<u64, i32> {
        let size = self.size.load(Ordering::Relaxed);
        if size != u64::MAX {
            return Ok(size);
        }
        let sz = self.contents.size(sqlite)? as u64;
        self.size.store(sz, Ordering::Relaxed);
        Ok(sz)
    }
}

pub struct ArchetypeFS {
    sqlite: Sqlite,
    file_list: Vec<FileEntry>,
    db_attrs: DbAttrs,
}

impl<'db> ArchetypeFS {
    pub fn new(sqlite: Sqlite) -> anyhow::Result<Self> {
        let mut file_list = vec![
            FileEntry::newfile(String::new(), Box::new(NotImplemented{})),
            FileEntry::newdir(String::new(), vec![SCHEMA_INO, TABLE_DIR_INO]),
            FileEntry::newfile(SCHEMA_NAME.to_string(), Box::new(SchemaContents{})),
            FileEntry::newdir(TABLE_DIR_NAME.to_string(), vec![]),
        ];

        let mut next_ino = file_list.len() as u64;

        for table in sqlite.tables()? {
            file_list.push(FileEntry::newfile(
                table.to_string(), 
                Box::new(TableContents{table: table.to_string()})
            ));
            file_list[TABLE_DIR_INO as usize].children.push(next_ino);
            next_ino += 1;
        }

        let db_attrs = sqlite.db_attrs()?;

        Ok(Self {sqlite, file_list, db_attrs})
    }

    fn genattr(&self, ino: u64, size: u64, isdir: bool) -> FileAttr {
        let blocks = if size == 0 {
            0
        } else {
            (size - 1) / BLOCK_SIZE as u64 + 1
        };
        let kind = if isdir {
            fuser::FileType::Directory
        } else {
            fuser::FileType::RegularFile
        };
        
        FileAttr{
            ino,
            size,
            blocks,
            atime: self.db_attrs.atime,
            mtime: self.db_attrs.mtime,
            ctime: self.db_attrs.ctime,
            crtime: self.db_attrs.crtime,
            kind,
            perm: 0755,
            nlink: 0,
            uid: 0,
            gid: 0,
            rdev: 0,
            blksize: BLOCK_SIZE,
            flags: 0
        }
    }

    fn get_entry(&self, ino: u64, as_dir: bool) -> Result<&FileEntry, c_int> {
        if ino < FUSE_ROOT_ID || ino >= self.file_list.len() as u64 {
            return Err(ENOENT);
        }
        let entry = &self.file_list[ino as usize];
        if as_dir && !entry.isdir {
            return Err(ENOTDIR);
        }
        if !as_dir && entry.isdir {
            return Err(EISDIR);
        }
        Ok(entry)
    }

    fn get_contents(&mut self, ino: u64, offset: usize, size: usize) -> Result<Vec<u8>, c_int> {
        if ino < FUSE_ROOT_ID || ino >= self.file_list.len() as u64 {
            return Err(ENOENT);
        }
        let entry = &mut self.file_list[ino as usize];
        if entry.isdir {
            return Err(EISDIR);
        }
        entry.contents.gen_contents(&mut self.sqlite, offset, size)
    }
}

impl Filesystem for ArchetypeFS {
    fn lookup(&mut self, _req: &Request<'_>, parent: u64, name: &OsStr, reply: ReplyEntry) {
        debug!("lookup parent: {} name: {}", parent, name.to_str().unwrap_or("Unrepresentable as utf-8"));
        let entry = match self.get_entry(parent, true) {
            Ok(entry) => entry,
            Err(e) => {
                reply.error(e);
                return;
            }
        };
        for cino in &entry.children {
            let child = &self.file_list[*cino as usize];
            if name.as_encoded_bytes() == child.name.as_bytes() {
                let size = match child.get_size(&self.sqlite) {
                    Ok(s) => s,
                    Err(e) => {
                        reply.error(e);
                        return;
                    }
                };
                reply.entry(&Duration::default(), &self.genattr(*cino, size, child.isdir), 0);
                return;
            }
        }
        reply.error(ENOENT);
    }

    fn getattr(&mut self, _req: &Request<'_>, ino: u64, fh: Option<u64>, reply: ReplyAttr) {
        debug!("getattr ino: {} FH: {}", ino, fh.unwrap_or(0));
        if ino < FUSE_ROOT_ID || ino >= self.file_list.len() as u64 {
            reply.error(ENOENT);
            return;
        }
        let entry = &mut self.file_list[ino as usize];
        let size = match entry.get_size(&mut self.sqlite) {
            Ok(sz) => sz,
            Err(e) => {
                reply.error(e);
                return;
            }
        };
        let isdir = entry.isdir;
        let attr = self.genattr(ino, size, isdir);
        reply.attr(&Duration::default(), &attr);
    }

    fn opendir(&mut self, _req: &Request<'_>, ino: u64, flags: i32, reply: ReplyOpen) {
        debug!("opendir ino: {} flags: {}", ino, flags);
        reply.error(ENOSYS);
    }

    fn readdir(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        mut reply: ReplyDirectory,
    ) {
        debug!("readdir ino: {} fh: {} offset: {}", ino, fh, offset);
        let entry = match self.get_entry(ino, true) {
            Ok(entry) => entry,
            Err(e) => {
                reply.error(e);
                return;
            }
        };
        for cino in &entry.children {
            if *cino as i64 > offset {
                let child = &self.file_list[*cino as usize];
                if reply.add(*cino, *cino as i64, child.kind(), &child.name) {
                    break
                }
            }
        }
        reply.ok();
    }

    fn read(
        &mut self,
        _req: &Request<'_>,
        ino: u64,
        fh: u64,
        offset: i64,
        size: u32,
        flags: i32,
        _lock_owner: Option<u64>,
        reply: ReplyData,
    ) {
        debug!("read ino: {} fh: {} offset: {} size: {} flags: {}", ino, fh, offset, size, flags);
        let size = size as usize;
        let offset = offset as usize;
        match self.get_contents(ino, offset, size) {
            Ok(content) => reply.data(&content[offset..content.len()]),
            Err(e) => {
                reply.error(e);
                return;
            }
        }
    }
}