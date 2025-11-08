
use std::{collections::HashMap};

use log::debug;
use rusqlite::{types::ValueRef, Connection, Statement};

const TABLE_LIST_SQL: &'static str = "
    SELECT name
    FROM pragma_table_list
    WHERE
        schema=?1
        AND type='table'
        AND name NOT LIKE 'sqlite_%'
";

const TABLE_INFO_SQL: &'static str = "
    SELECT *
    FROM pragma_table_info(?1)
";

const SCHEMA_SQL: &'static str = "
    SELECT sql
    FROM sqlite_schema
";

const RAND_32B_SEED: i64 = 0x18577E07;

#[derive(Debug)]
pub struct Column<'a> {
    name: &'a str,
    value: ValueRef<'a>
}

pub fn to_json_value(value: &ValueRef) -> serde_json::Value {
    match value {
        ValueRef::Null => serde_json::Value::Null,
        ValueRef::Integer(i) => serde_json::Value::Number(serde_json::Number::from_i128(*i as i128).unwrap()),
        ValueRef::Real(f) => serde_json::Value::Number(serde_json::Number::from_f64(*f).unwrap()),
        ValueRef::Text(v) => serde_json::Value::String(String::from_utf8_lossy(v).into_owned()),
        ValueRef::Blob(v) => serde_json::Value::String(String::from_utf8_lossy(v).into_owned()),
    }
}

pub fn to_json_row(columns: &[Column]) -> serde_json::Value {
    let mut map = serde_json::Map::with_capacity(columns.len());
    for col in columns {
        let val = to_json_value(&col.value);
        let _ = map.insert(col.name.to_owned(), val);
    }
    serde_json::Value::Object(map)
}

fn find_idx(a: &[(f64, usize)], offset: usize) -> usize {
    if a.len() == 0 {
        return 0;
    }
    if offset >= a[a.len() - 1].1 {
        return a.len() - 1
    }
    let mut lo = 0;
    let mut hi = a.len() - 1;

    loop {
        let mid = lo + (hi - lo) / 2;

        if offset >= a[mid].1 && offset < a[mid + 1].1 {
            return mid
        } else if offset >= a[mid + 1].1 {
            lo = mid + 1;
        } else {
            hi = mid - 1;
        }
    }

}

#[derive(Debug)]
pub struct ColumnInfo {
    name: String,
    notnull: bool,
    pk: u8
}

struct TableQueries<'conn> {
    query_all_stmt: Statement<'conn>,
    query_range_stmt: Statement<'conn>,
}

pub struct TableInfo<'conn> {
    name: String,
    columns: Vec<ColumnInfo>,
    rowcount: usize,
    size: Option<usize>,
    queries: TableQueries<'conn>,
    cached_offsets: Option<Vec<(f64, usize)>>
}

impl<'conn> TableInfo<'conn> {

    pub fn iter_all<F>(&mut self, mut f: F) -> rusqlite::Result<()>
    where F: for <'a> FnMut(f64, &'a[Column<'a>])
    {
        self.queries.query_all_stmt.query_map([], |r| {
            let mut fields: Vec<Column> = vec![];
            let rowid = r.get_ref(0)?.as_f64()?;
            for (idx, column) in self.columns.iter().enumerate() {
                let value = r.get_ref(idx + 1)?;
                fields.push(Column{ name: &column.name, value });
            }
            f(rowid, &fields);
            Ok(())
        })?
            .collect::<rusqlite::Result<()>>()
    }

    pub fn iter_range<F>(&mut self, start_id: f64, count: usize, mut f: F) -> rusqlite::Result<()>
    where F: for <'a> FnMut(f64, &'a[Column<'a>])
    {
        self.queries.query_range_stmt.query_map([start_id, count as f64], |r| {
            let mut fields: Vec<Column> = vec![];
            let rowid = r.get_ref(0)?.as_f64()?;
            for (idx, column) in self.columns.iter().enumerate() {
                let value = r.get_ref(idx + 1)?;
                fields.push(Column{ name: &column.name, value });
            }
            f(rowid, &fields);
            Ok(())
        })?
            .collect::<rusqlite::Result<()>>()
    }

    fn fill_offset_cache<'a>(&'a mut self) -> rusqlite::Result<()> {
        let mut offsets = vec![];
        let mut curoffset = 0;
        self.iter_all(|id, c| {
            let jsonstr = serde_json::to_string(&to_json_row(c)).unwrap();
            offsets.push((id, curoffset));
            curoffset += jsonstr.as_bytes().len() + 1; // include new line character
        })?;
        self.cached_offsets = Some(offsets);
        self.size = Some(curoffset);
        Ok(())
    }

    fn get_idx<'a>(&'a mut self, offset: usize) -> rusqlite::Result<usize> {
        if let None = self.cached_offsets {
            self.fill_offset_cache()?;
        }

        Ok(find_idx(self.cached_offsets.as_ref().unwrap(), offset))
    }

    fn get_id_count<'a>(&'a mut self, offset: usize, size: usize) -> rusqlite::Result<(usize, usize)> {
        let idx1 = self.get_idx(offset)?;
        let idx2 = self.get_idx(offset + size)?;
        Ok((idx1, idx2 - idx1 + 1))
    }

    pub fn read_offset<'a>(&'a mut self, offset: usize, size: usize) -> rusqlite::Result<Vec<u8>> {
        let (id, realoffset, count) = {
            let (startidx, count) = self.get_id_count(offset, size)?;
            let offsets = self.cached_offsets.as_ref().unwrap();
            if startidx >= offsets.len() {
                (0.0, 0, 0)
            } else {
                (offsets[startidx].0, offsets[startidx].1, count)
            }
        };
        let mut jsons = vec![];
        self.iter_range(id, count, |_rowid, cols| {
            jsons.push(serde_json::to_string(&to_json_row(cols)).unwrap() + "\n");
        })?;

        let json = jsons.join("");
        let jsonstr = json.as_bytes();

        debug!("offset: {}, size: {}, realoffset: {}, jsonlen: {}", offset, size, realoffset, jsonstr.len());
        let start = offset - realoffset;
        let mut end = start + size;
        if start > jsonstr.len() {
            return Ok(Vec::new());
        }
        if end > jsonstr.len() {
            end = jsonstr.len();
        }
        Ok(jsonstr[start..end].to_vec())
    }

    pub fn get_size(&mut self) -> rusqlite::Result<usize> {
        if self.size.is_none() {
            self.fill_offset_cache()?;
        }
        Ok(self.size.unwrap())
    }
}

pub struct SqliteManager<'conn> {
    conn: &'conn Connection,
    table_query: Statement<'conn>,
    table_info_query: Statement<'conn>,
    schema_query: Statement<'conn>,
    table_caches: HashMap<String, TableInfo<'conn>>,
}

impl<'conn> SqliteManager<'conn> {
    pub fn new(conn: &'conn Connection) -> rusqlite::Result<Self> {
        let table_query = conn.prepare(TABLE_LIST_SQL)?;
        let table_info_query = conn.prepare(TABLE_INFO_SQL)?;
        let schema_query = conn.prepare(SCHEMA_SQL)?;
        Ok(Self {
            conn,
            table_query,
            table_info_query,
            schema_query,
            table_caches: HashMap::new()
        })
    }

    pub fn reset(&mut self) {
        self.table_caches.drain();
    }

    pub fn tables(&mut self) -> rusqlite::Result<Vec<String>> {
        let dbname = self.conn.db_name(0)?;

        self.table_query.query_map([dbname], |row| {
            Ok(row.get::<_, String>(0)?)
        })?
            .collect::<rusqlite::Result<Vec<_>>>()
    }

    pub fn load_table_info(&mut self, table: &str) -> rusqlite::Result<()> {
        let columns = self.table_info_query.query_map([&table], |row| {
            Ok(ColumnInfo {
                name: row.get(1)?,
                notnull: row.get(3)?,
                pk: row.get(5)?,
            })
        })?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        let rowcountsql = format!("
            SELECT COUNT(*)
            FROM {}
        ", &table);
        let mut rowcountstmt = self.conn.prepare(&rowcountsql)?;
        let rowcount = rowcountstmt.query_one([], |row| {
            row.get::<_, usize>(0)
        })?;

        let colnames = &columns.iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>()
            .join(",");

        let row_id = format!("SIN((rowid | {}) & (~(rowid & {})))", RAND_32B_SEED, RAND_32B_SEED);

        let query_all_stmt_sql = format!("
            SELECT {},{}
            FROM {}
            ORDER BY {}
        ", row_id, colnames, table, row_id);

        println!("{}", query_all_stmt_sql);

        let query_all_stmt = self.conn.prepare(&query_all_stmt_sql)
            .unwrap_or_else(|e| {
                panic!("Error with query_all_stmt: {}", e);
            });

        let query_range_stmt_sql = format!("
            SELECT {},{}
            FROM {}
            WHERE {} >= ?1
            ORDER BY {}
            LIMIT ?2
        ", row_id, colnames, table, row_id, row_id);

        let query_range_stmt = self.conn.prepare(&query_range_stmt_sql)
            .unwrap_or_else(|e| {
                panic!("Error with query_range_stmt: {}", e);
            });
        let queries = TableQueries {
            query_all_stmt,
            query_range_stmt
        };

        let table_info = TableInfo {
            name: table.to_owned(),
            columns,
            rowcount,
            size: None,
            queries,
            cached_offsets: None
        };

        self.table_caches.insert(table.to_owned(), table_info);
        Ok(())
    }

    pub fn schema(&mut self) -> rusqlite::Result<String> {
        let schemastr = self.schema_query.query_map([], |row| {
            row.get::<_, Option<String>>(0)
        })?
            .flatten()
            .filter_map(|s| s)
            .map(|s| s + ";\n")
            .collect::<Vec<_>>()
            .join("");
        Ok(schemastr)
    }

    pub fn table_size(&mut self, table: &str) -> rusqlite::Result<usize> {
        if !self.table_caches.contains_key(table) {
            self.load_table_info(table)?;
        }
        self.table_caches
            .get_mut(table)
            .unwrap()
            .get_size()
    }

    pub fn read_offset(&mut self, table: &str, offset: usize, size: usize) -> rusqlite::Result<Vec<u8>> {
        if !self.table_caches.contains_key(table) {
            self.load_table_info(table)?;
        }
        self.table_caches
            .get_mut(table)
            .unwrap()
            .read_offset(offset, size)
    }
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_find_idx() {
        let mut a = vec![];
        assert_eq!(0, find_idx(&a, 0));

        a.push((0.0, 0));
        assert_eq!(0, find_idx(&a, 0));
        assert_eq!(0, find_idx(&a, 63));

        a.push((2.0, 64));
        assert_eq!(0, find_idx(&a, 0));
        assert_eq!(0, find_idx(&a, 63));
        assert_eq!(1, find_idx(&a, 64));
        assert_eq!(1, find_idx(&a, 104));

        a.push((3.0, 128));
        assert_eq!(0, find_idx(&a, 0));
        assert_eq!(0, find_idx(&a, 63));
        assert_eq!(1, find_idx(&a, 64));
        assert_eq!(1, find_idx(&a, 104));
        assert_eq!(2, find_idx(&a, 128));
        assert_eq!(2, find_idx(&a, 148));

        a.push((4.0, 198));
        assert_eq!(0, find_idx(&a, 0));
        assert_eq!(0, find_idx(&a, 63));
        assert_eq!(1, find_idx(&a, 64));
        assert_eq!(1, find_idx(&a, 104));
        assert_eq!(2, find_idx(&a, 128));
        assert_eq!(2, find_idx(&a, 148));
        assert_eq!(3, find_idx(&a, 198));
        assert_eq!(3, find_idx(&a, 248));
    }
}