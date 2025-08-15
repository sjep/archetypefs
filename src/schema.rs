
use std::{collections::HashMap};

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

fn find_idx(a: &[(i64, usize)], offset: usize) -> usize {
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

#[derive(Debug)]
pub struct TableInfo {
    name: String,
    columns: Vec<ColumnInfo>,
    ididx: usize,
    size: usize,
    cached_offsets: Option<Vec<(i64, usize)>>
}

impl TableInfo {
    fn new<'conn>(table: String, sqlite: &mut SqliteManager<'conn>) -> rusqlite::Result<Self> {
        let columns = sqlite.table_info_query.query_map([&table], |row| {
            Ok(ColumnInfo {
                name: row.get(1)?,
                notnull: row.get(3)?,
                pk: row.get(5)?,
            })
        })?
            .collect::<rusqlite::Result<Vec<_>>>()?;

        let sizesql = format!("
            SELECT COUNT(*)
            FROM {}
        ", &table);
        let mut sizestmt = sqlite.conn.prepare(&sizesql)?;
        let size = sizestmt.query_one([], |row| {
            row.get::<_, usize>(0)
        })?;

        let colnames = &columns.iter()
            .map(|c| c.name.as_str())
            .collect::<Vec<_>>()
            .join(",");

        let idcols = &columns.iter()
            .enumerate()
            .filter(|(idx, c)| c.pk != 0)
            .collect::<Vec<_>>();
        if idcols.len() != 1 {
            panic!("Archetypefs only supports 1 pk column.")
        }
        let (ididx, idcol) = idcols[0];
        let idname = &idcol.name;

        let query_all_stmt_sql = format!("
            SELECT {}
            FROM {}
            ORDER BY {}
        ", colnames, table, idname);

        let query_all_stmt = sqlite.conn.prepare(&query_all_stmt_sql)?;

        let query_range_stmt_sql = format!("
            SELECT {}
            FROM {}
            WHERE {} >= ?1
            ORDER BY {}
            LIMIT ?2
        ", colnames, table, idname, idname);

        let query_range_stmt = sqlite.conn.prepare(&query_range_stmt_sql)?;
        let table_queries = TableQueries {
            query_all_stmt,
            query_range_stmt
        };
        sqlite.table_queries.insert(table.to_owned(), table_queries);

        Ok(Self {
            name: table,
            columns,
            ididx,
            size,
            cached_offsets: None
        })
    }

    pub fn iter_all<'conn, F>(&mut self, sqlmgr: &mut SqliteManager<'conn>, mut f: F) -> rusqlite::Result<()>
    where F: for <'a> FnMut(&'a[Column<'a>])
    {
        let table_queries = sqlmgr.table_queries.get_mut(&self.name).unwrap();
        table_queries.query_all_stmt.query_map([], |r| {
            let mut fields: Vec<Column> = vec![];
            for (idx, column) in self.columns.iter().enumerate() {
                let value = r.get_ref(idx)?;
                fields.push(Column{ name: &column.name, value });
            }
            f(&fields);
            Ok(())
        })?
            .collect::<rusqlite::Result<()>>()
    }

    pub fn iter_range<'conn, F>(&mut self, sqlmgr: &mut SqliteManager<'conn>, start_id: i64, count: usize, mut f: F) -> rusqlite::Result<()>
    where F: for <'a> FnMut(&'a[Column<'a>])
    {
        let table_queries = sqlmgr.table_queries.get_mut(&self.name).unwrap();
        table_queries.query_range_stmt.query_map([start_id, count as i64], |r| {
            let mut fields: Vec<Column> = vec![];
            for (idx, column) in self.columns.iter().enumerate() {
                let value = r.get_ref(idx)?;
                fields.push(Column{ name: &column.name, value });
            }
            f(&fields);
            Ok(())
        })?
            .collect::<rusqlite::Result<()>>()
    }

    fn fill_offset_cache<'a, 'conn>(&'a mut self, sqlmgr: &'a mut SqliteManager<'conn>) -> rusqlite::Result<()> {
        let ididx = self.ididx;
        let mut offsets = vec![];
        let mut curoffset = 0;
        self.iter_all(sqlmgr, |c| {
            let id = c[ididx].value.as_i64().expect("Only integer-based primary keys supported");
            let jsonstr = serde_json::to_string(&to_json_row(c)).unwrap();
            offsets.push((id, curoffset));
            curoffset += jsonstr.as_bytes().len() + 1; // include new line character
        })?;
        self.cached_offsets = Some(offsets);
        Ok(())
    }

    fn get_idx<'a, 'conn>(&'a mut self, sqlmgr: &'a mut SqliteManager<'conn>, offset: usize) -> rusqlite::Result<usize> {
        if let None = self.cached_offsets {
            self.fill_offset_cache(sqlmgr)?;
        }

        Ok(find_idx(self.cached_offsets.as_ref().unwrap(), offset))
    }

    fn get_id_count<'a, 'conn>(&'a mut self, sqlmgr: &'a mut SqliteManager<'conn>, offset: usize, size: usize) -> rusqlite::Result<(usize, usize)> {
        let idx1 = self.get_idx(sqlmgr, offset)?;
        let idx2 = self.get_idx(sqlmgr, offset + size)?;
        Ok((idx1, idx2 - idx1 + 1))
    }

    pub fn read_offset<'a, 'conn>(&'a mut self, sqlmgr: &'a mut SqliteManager<'conn>, offset: usize, size: usize) -> rusqlite::Result<Vec<u8>> {
        let (id, realoffset, count) = {
            let (startidx, count) = self.get_id_count(sqlmgr, offset, size)?;
            let offsets = self.cached_offsets.as_ref().unwrap();
            if startidx >= offsets.len() {
                (0, 0, 0)
            } else {
                (offsets[startidx].0, offsets[startidx].1, count)
            }
        };
        let mut jsons = vec![];
        self.iter_range(sqlmgr, id, count, |cols| {
            jsons.push(serde_json::to_string(&to_json_row(cols)).unwrap());
        })?;
        let json = jsons.join("\n");
        let jsonstr = json.as_bytes();
        let start = offset - realoffset;
        if start > jsonstr.len() {
            return Ok(Vec::new());
        }
        Ok(jsonstr[start..(start + size)].to_vec())
    }

    pub fn get_size(&self) -> usize {
        self.size
    }
}

struct TableQueries<'conn> {
    query_all_stmt: Statement<'conn>,
    query_range_stmt: Statement<'conn>,
}

pub struct SqliteManager<'conn> {
    conn: &'conn Connection,
    table_query: Statement<'conn>,
    table_info_query: Statement<'conn>,
    schema_query: Statement<'conn>,
    table_queries: HashMap<String, TableQueries<'conn>>,
    table_caches: HashMap<String, TableInfo>,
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
            table_queries: HashMap::new(),
            table_caches: HashMap::new()
        })
    }

    pub fn tables(&mut self) -> rusqlite::Result<Vec<String>> {
        let dbname = self.conn.db_name(0)?;

        self.table_query.query_map([dbname], |row| {
            Ok(row.get::<_, String>(0)?)
        })?
            .collect::<rusqlite::Result<Vec<_>>>()
    }

    pub fn table_info<F, O>(&mut self, table: &str) -> rusqlite::Result<&TableInfo>
    where F: Fn(&mut TableInfo, &mut Self) -> O {
        if !self.table_caches.contains_key(table) {
            let ti = TableInfo::new(table.to_owned(), self)?;
            self.table_caches.insert(table.to_owned(), ti);
        }
        Ok(self.table_caches.get_mut(table).unwrap())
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
}


#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_find_idx() {
        let mut a = vec![];
        assert_eq!(0, find_idx(&a, 0));

        a.push((0, 0));
        assert_eq!(0, find_idx(&a, 0));
        assert_eq!(0, find_idx(&a, 63));

        a.push((2, 64));
        assert_eq!(0, find_idx(&a, 0));
        assert_eq!(0, find_idx(&a, 63));
        assert_eq!(1, find_idx(&a, 64));
        assert_eq!(1, find_idx(&a, 104));

        a.push((3, 128));
        assert_eq!(0, find_idx(&a, 0));
        assert_eq!(0, find_idx(&a, 63));
        assert_eq!(1, find_idx(&a, 64));
        assert_eq!(1, find_idx(&a, 104));
        assert_eq!(2, find_idx(&a, 128));
        assert_eq!(2, find_idx(&a, 148));

        a.push((4, 198));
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