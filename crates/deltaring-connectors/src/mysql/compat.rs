//! MySQL & Derivative Capability Matrix (`mysql::compat`).
//!
//! Derives version- and flavor-gated capabilities from the MySQL HandshakeV10 `server_version`
//! banner so legacy MySQL 5.5/5.6/5.7, modern MySQL 8.0/8.4/9.x, MariaDB 10/11, TiDB, OceanBase,
//! and PolarDB each execute safe DDL, DML, XA 2PC, and binlog fence queries with zero extra
//! branching on the T1 MySQL 8.0.19+/8.4/9.x fast path.

#![forbid(unsafe_code)]

use super::flavor::{detect_mysql_flavor, parse_mysql_version_tuple, MysqlServerFlavor};

/// Default InnoDB max index key prefix on modern MySQL `>= 5.7.7` (`innodb_large_prefix=ON`,
/// `ROW_FORMAT=DYNAMIC`) and derivatives.
pub const MYSQL_MODERN_MAX_INDEX_KEY_BYTES: usize = 3072;
/// Stock InnoDB max index key prefix on upstream MySQL `< 5.7.7` (`Antelope` / `COMPACT`).
pub const MYSQL_LEGACY_MAX_INDEX_KEY_BYTES: usize = 767;

/// Capability flags derived from the MySQL wire handshake banner (`flavor` + `(major, minor, patch)`).
#[derive(Copy, Clone, Debug, PartialEq, Eq)]
pub struct MysqlServerCapabilities {
    pub flavor: MysqlServerFlavor,
    pub version: (u32, u32, u32),
    /// Upstream MySQL `>= 8.0.19`: supports `INSERT ... VALUES (...) AS _qn ON DUPLICATE KEY UPDATE`.
    pub supports_insert_row_alias: bool,
    /// Upstream MySQL `>= 8.2.0`: uses `SHOW BINARY LOG STATUS` instead of `SHOW MASTER STATUS`.
    pub uses_binary_log_status: bool,
    /// Persistent `XA PREPARE` across client disconnect (`WL#7194` in MySQL 5.7.7+; unsupported on
    /// MySQL `< 5.7.7` and TiDB).
    pub supports_persistent_xa: bool,
    /// Native `JSON` column DDL (`MySQL >= 5.7.8`, `MariaDB >= 10.2.7`, TiDB/OceanBase/PolarDB).
    pub supports_json_type: bool,
    /// `ALTER TABLE ... RENAME COLUMN old TO new` (`MySQL >= 8.0.3`, `MariaDB >= 10.5.2`,
    /// TiDB/OceanBase/PolarDB); older servers must use `CHANGE COLUMN old new <type> <nullability>`.
    pub supports_rename_column: bool,
    /// Fractional seconds precision (`DATETIME(6)` / `TIME(6)`) introduced in MySQL 5.6.4.
    pub supports_fsp_temporal: bool,
    /// `@@binlog_row_image` system variable (`MySQL >= 5.6.2`, `MariaDB >= 10.0`, PolarDB).
    pub supports_binlog_row_image: bool,
    /// Native GTID replication (`MySQL >= 5.6.5`, `MariaDB >= 10.0`, PolarDB).
    pub supports_gtid: bool,
    /// Safe InnoDB primary/secondary index key byte limit (`767` on MySQL `< 5.7.7`, `3072` otherwise).
    pub max_index_key_bytes: usize,
}

impl Default for MysqlServerCapabilities {
    /// T1 MySQL 8.0.19+/8.4/9.x baseline (zero extra branching on modern servers).
    fn default() -> Self {
        Self::from_flavor_and_version(MysqlServerFlavor::Mysql8, (8, 4, 0))
    }
}

/// Parses `(major, minor, patch)` from a server banner, stripping MariaDB's `"5.5.5-"`
/// replication compatibility prefix when present (e.g. `"5.5.5-10.11.6-MariaDB-log"` -> `(10, 11, 6)`).
pub(crate) fn parse_version_for_flavor(
    flavor: MysqlServerFlavor,
    server_version: &str,
) -> Option<(u32, u32, u32)> {
    let trimmed = server_version.trim();
    let effective = if flavor == MysqlServerFlavor::MariaDb {
        match trimmed.strip_prefix("5.5.5-") {
            Some(rest) if rest.as_bytes().first().is_some_and(u8::is_ascii_digit) => rest,
            _ => trimmed,
        }
    } else {
        trimmed
    };
    parse_mysql_version_tuple(effective)
}

const fn ver_ge(v: (u32, u32, u32), min: (u32, u32, u32)) -> bool {
    v.0 > min.0 || (v.0 == min.0 && (v.1 > min.1 || (v.1 == min.1 && v.2 >= min.2)))
}

impl MysqlServerCapabilities {
    /// Derives server capabilities from the HandshakeV10 `server_version` banner.
    pub fn from_handshake(server_version: &str) -> Self {
        let flavor = detect_mysql_flavor(server_version);
        let version = parse_version_for_flavor(flavor, server_version).unwrap_or((0, 0, 0));
        Self::from_flavor_and_version(flavor, version)
    }

    /// Derives server capabilities from a classified [`MysqlServerFlavor`] and `(major, minor, patch)`.
    pub const fn from_flavor_and_version(
        flavor: MysqlServerFlavor,
        version: (u32, u32, u32),
    ) -> Self {
        let is_mysql = matches!(flavor, MysqlServerFlavor::Mysql8);

        let supports_insert_row_alias = is_mysql && ver_ge(version, (8, 0, 19));
        let uses_binary_log_status = is_mysql && ver_ge(version, (8, 2, 0));
        let supports_persistent_xa = match flavor {
            MysqlServerFlavor::TiDb => false,
            MysqlServerFlavor::Mysql8 => ver_ge(version, (5, 7, 7)),
            MysqlServerFlavor::MariaDb
            | MysqlServerFlavor::OceanBase
            | MysqlServerFlavor::PolarDb => true,
        };
        let supports_json_type = match flavor {
            MysqlServerFlavor::Mysql8 => ver_ge(version, (5, 7, 8)),
            MysqlServerFlavor::MariaDb => ver_ge(version, (10, 2, 7)),
            MysqlServerFlavor::TiDb
            | MysqlServerFlavor::OceanBase
            | MysqlServerFlavor::PolarDb => true,
        };
        let supports_rename_column = match flavor {
            MysqlServerFlavor::Mysql8 => ver_ge(version, (8, 0, 3)),
            MysqlServerFlavor::MariaDb => ver_ge(version, (10, 5, 2)),
            MysqlServerFlavor::TiDb
            | MysqlServerFlavor::OceanBase
            | MysqlServerFlavor::PolarDb => true,
        };
        let supports_fsp_temporal = match flavor {
            MysqlServerFlavor::Mysql8 => ver_ge(version, (5, 6, 4)),
            MysqlServerFlavor::MariaDb
            | MysqlServerFlavor::TiDb
            | MysqlServerFlavor::OceanBase
            | MysqlServerFlavor::PolarDb => true,
        };
        let supports_binlog_row_image = match flavor {
            MysqlServerFlavor::Mysql8 => ver_ge(version, (5, 6, 2)),
            MysqlServerFlavor::MariaDb => ver_ge(version, (10, 0, 0)),
            MysqlServerFlavor::PolarDb => true,
            MysqlServerFlavor::TiDb | MysqlServerFlavor::OceanBase => false,
        };
        let supports_gtid = match flavor {
            MysqlServerFlavor::Mysql8 => ver_ge(version, (5, 6, 5)),
            MysqlServerFlavor::MariaDb => ver_ge(version, (10, 0, 0)),
            MysqlServerFlavor::PolarDb => true,
            MysqlServerFlavor::TiDb | MysqlServerFlavor::OceanBase => false,
        };
        let max_index_key_bytes = if is_mysql && !ver_ge(version, (5, 7, 7)) {
            MYSQL_LEGACY_MAX_INDEX_KEY_BYTES
        } else {
            MYSQL_MODERN_MAX_INDEX_KEY_BYTES
        };

        Self {
            flavor,
            version,
            supports_insert_row_alias,
            uses_binary_log_status,
            supports_persistent_xa,
            supports_json_type,
            supports_rename_column,
            supports_fsp_temporal,
            supports_binlog_row_image,
            supports_gtid,
            max_index_key_bytes,
        }
    }

    /// Actionable diagnostic explaining why `commit_mode = xa_2pc` is rejected on this server.
    pub fn xa_unsupported_reason(self) -> String {
        let (maj, min, pat) = self.version;
        if self.flavor == MysqlServerFlavor::TiDb {
            format!(
                "TiDB ({maj}.{min}.{pat}) does not support commit_mode: xa_2pc; switch to commit_mode: single_txn_ledger"
            )
        } else {
            format!(
                "MySQL {maj}.{min}.{pat} (< 5.7.7) rolls back XA PREPARE transactions on client disconnect (WL#7194), breaking 2PC recovery; switch to commit_mode: single_txn_ledger"
            )
        }
    }
}

#[cfg(test)]
mod tests {
    use std::io::{Read, Write};
    use std::net::{TcpListener, TcpStream};
    use std::sync::{Arc, Mutex};
    use std::thread;

    use arrow_schema::{DataType, Field, Schema, TimeUnit};
    use deltaring_connector::{
        with_logical_type, ColumnEvolution, ConnectorError, DoctorStatus, LogicalType,
        MultiplexedCdcStream, MysqlSinkCommitMode, TableId, TransactionalTableSink, WriteMode,
    };

    use super::*;
    use crate::mysql::binlog::{MysqlBinlogCursor, MysqlBinlogStream};
    use crate::mysql::doctor_cloud::check_mysql_sink_cloud;
    use crate::mysql::sink::{MysqlCommitMode, MysqlTransactionalSink};
    use crate::mysql::sink_ddl::{
        field_to_mysql_sql_with_caps, render_mysql_alter_table_sql_with_caps,
        render_mysql_create_table_sql_with_caps,
    };
    use crate::mysql::source::MysqlSqlExecutor;
    use crate::mysql::wire::{MysqlClientConfig, MysqlError, MysqlQueryResult, MysqlWireClient};

    #[test]
    fn capability_version_matrix_covers_all_cliffs_and_derivatives() {
        let def = MysqlServerCapabilities::default();
        assert_eq!(def.flavor, MysqlServerFlavor::Mysql8);
        assert!(def.supports_insert_row_alias);
        assert!(def.uses_binary_log_status);
        assert!(def.supports_persistent_xa);
        assert!(def.supports_json_type);
        assert!(def.supports_rename_column);
        assert!(def.supports_fsp_temporal);
        assert!(def.supports_binlog_row_image);
        assert!(def.supports_gtid);
        assert_eq!(def.max_index_key_bytes, 3072);

        // (banner, flavor, ver, row_alias, binlog_status, xa, json, rename, fsp, row_img, gtid, max_key)
        #[allow(clippy::type_complexity)]
        let cases: &[(&str, MysqlServerFlavor, (u32, u32, u32), bool, bool, bool, bool, bool, bool, bool, bool, usize)] = &[
            ("5.5.62", MysqlServerFlavor::Mysql8, (5, 5, 62), false, false, false, false, false, false, false, false, 767),
            ("5.6.51", MysqlServerFlavor::Mysql8, (5, 6, 51), false, false, false, false, false, true, true, true, 767),
            ("5.7.6-m16", MysqlServerFlavor::Mysql8, (5, 7, 6), false, false, false, false, false, true, true, true, 767),
            ("5.7.7-rc", MysqlServerFlavor::Mysql8, (5, 7, 7), false, false, true, false, false, true, true, true, 3072),
            ("5.7.8-rc", MysqlServerFlavor::Mysql8, (5, 7, 8), false, false, true, true, false, true, true, true, 3072),
            ("8.0.2", MysqlServerFlavor::Mysql8, (8, 0, 2), false, false, true, true, false, true, true, true, 3072),
            ("8.0.3-rc", MysqlServerFlavor::Mysql8, (8, 0, 3), false, false, true, true, true, true, true, true, 3072),
            ("8.0.18", MysqlServerFlavor::Mysql8, (8, 0, 18), false, false, true, true, true, true, true, true, 3072),
            ("8.0.19", MysqlServerFlavor::Mysql8, (8, 0, 19), true, false, true, true, true, true, true, true, 3072),
            ("8.2.0", MysqlServerFlavor::Mysql8, (8, 2, 0), true, true, true, true, true, true, true, true, 3072),
            ("8.4.3-Percona", MysqlServerFlavor::Mysql8, (8, 4, 3), true, true, true, true, true, true, true, true, 3072),
            ("9.1.0", MysqlServerFlavor::Mysql8, (9, 1, 0), true, true, true, true, true, true, true, true, 3072),
            ("5.5.62-MariaDB", MysqlServerFlavor::MariaDb, (5, 5, 62), false, false, true, false, false, true, false, false, 3072),
            ("5.5.5-10.2.6-MariaDB", MysqlServerFlavor::MariaDb, (10, 2, 6), false, false, true, false, false, true, true, true, 3072),
            ("5.5.5-10.2.7-MariaDB", MysqlServerFlavor::MariaDb, (10, 2, 7), false, false, true, true, false, true, true, true, 3072),
            ("5.5.5-10.5.1-MariaDB", MysqlServerFlavor::MariaDb, (10, 5, 1), false, false, true, true, false, true, true, true, 3072),
            ("5.5.5-10.5.2-MariaDB", MysqlServerFlavor::MariaDb, (10, 5, 2), false, false, true, true, true, true, true, true, 3072),
            ("5.5.5-10.11.6-MariaDB-log", MysqlServerFlavor::MariaDb, (10, 11, 6), false, false, true, true, true, true, true, true, 3072),
            ("11.4.2-MariaDB-ubu2404", MysqlServerFlavor::MariaDb, (11, 4, 2), false, false, true, true, true, true, true, true, 3072),
            ("8.0.11-TiDB-v8.1.0", MysqlServerFlavor::TiDb, (8, 0, 11), false, false, false, true, true, true, false, false, 3072),
            ("5.7.25-OceanBase_CE-v4.2.1.0", MysqlServerFlavor::OceanBase, (5, 7, 25), false, false, true, true, true, true, false, false, 3072),
            ("8.0.2-X-Cluster-8.4.19", MysqlServerFlavor::PolarDb, (8, 0, 2), false, false, true, true, true, true, true, true, 3072),
            ("8.0.13-PolarDB", MysqlServerFlavor::PolarDb, (8, 0, 13), false, false, true, true, true, true, true, true, 3072),
        ];

        for &(banner, flv, ver, alias, bls, xa, json, ren, fsp, rimg, gtid, key_b) in cases {
            let c = MysqlServerCapabilities::from_handshake(banner);
            assert_eq!(c.flavor, flv, "flavor for {banner}");
            assert_eq!(c.version, ver, "version for {banner}");
            assert_eq!(c.supports_insert_row_alias, alias, "row_alias for {banner}");
            assert_eq!(c.uses_binary_log_status, bls, "binlog_status for {banner}");
            assert_eq!(c.supports_persistent_xa, xa, "persistent_xa for {banner}");
            assert_eq!(c.supports_json_type, json, "json for {banner}");
            assert_eq!(c.supports_rename_column, ren, "rename_column for {banner}");
            assert_eq!(c.supports_fsp_temporal, fsp, "fsp_temporal for {banner}");
            assert_eq!(c.supports_binlog_row_image, rimg, "binlog_row_image for {banner}");
            assert_eq!(c.supports_gtid, gtid, "gtid for {banner}");
            assert_eq!(c.max_index_key_bytes, key_b, "max_index_key_bytes for {banner}");
        }
    }

    #[test]
    fn capability_driven_ddl_golden_sql_across_mysql_55_56_57_80() {
        let caps55 = MysqlServerCapabilities::from_handshake("5.5.62");
        let caps56 = MysqlServerCapabilities::from_handshake("5.6.51");
        let caps80 = MysqlServerCapabilities::from_handshake("8.0.36");

        let json_f = with_logical_type(Field::new("doc", DataType::Utf8View, true), LogicalType::Json);
        let ts_f = Field::new("ts", DataType::Timestamp(TimeUnit::Microsecond, None), true);
        let tm_f = Field::new("tm", DataType::Time64(TimeUnit::Microsecond), true);
        let d64_f = Field::new("d64", DataType::Date64, true);

        assert_eq!(field_to_mysql_sql_with_caps(&json_f, caps55).unwrap(), "LONGTEXT");
        assert_eq!(field_to_mysql_sql_with_caps(&json_f, caps56).unwrap(), "LONGTEXT");
        assert_eq!(field_to_mysql_sql_with_caps(&json_f, caps80).unwrap(), "JSON");

        assert_eq!(field_to_mysql_sql_with_caps(&ts_f, caps55).unwrap(), "DATETIME");
        assert_eq!(field_to_mysql_sql_with_caps(&tm_f, caps55).unwrap(), "TIME");
        assert_eq!(field_to_mysql_sql_with_caps(&d64_f, caps55).unwrap(), "DATETIME");
        assert_eq!(field_to_mysql_sql_with_caps(&ts_f, caps56).unwrap(), "DATETIME(6)");
        assert_eq!(field_to_mysql_sql_with_caps(&tm_f, caps56).unwrap(), "TIME(6)");
        assert_eq!(field_to_mysql_sql_with_caps(&d64_f, caps56).unwrap(), "DATETIME(3)");

        // Single TEXT PK on 5.6 => VARCHAR(191) under utf8mb4 (767B cap); on 8.0 => VARCHAR(255)
        let schema = Schema::new(vec![
            Field::new("k", DataType::Utf8View, false),
            json_f.clone(),
            ts_f.clone(),
        ]);
        let ddl56 = render_mysql_create_table_sql_with_caps("app", "t", &schema, &["k".into()], caps56).unwrap();
        assert_eq!(
            ddl56,
            "CREATE TABLE IF NOT EXISTS `app`.`t` (`k` VARCHAR(191) NOT NULL, `doc` LONGTEXT NULL, `ts` DATETIME(6) NULL, PRIMARY KEY (`k`)) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4"
        );
        let ddl55 = render_mysql_create_table_sql_with_caps("app", "t", &schema, &["k".into()], caps55).unwrap();
        assert!(ddl55.contains("`k` VARCHAR(191) NOT NULL") && ddl55.contains("`ts` DATETIME NULL"));
        let ddl80 = render_mysql_create_table_sql_with_caps("app", "t", &schema, &["k".into()], caps80).unwrap();
        assert!(ddl80.contains("`k` VARCHAR(255) NOT NULL") && ddl80.contains("`doc` JSON NULL"));

        // Composite 2-col PK on 5.6 => VARCHAR(95) + VARBINARY(383)
        let comp = Schema::new(vec![
            Field::new("k1", DataType::Utf8View, false),
            Field::new("k2", DataType::BinaryView, false),
        ]);
        let ddl_comp = render_mysql_create_table_sql_with_caps(
            "app", "c", &comp, &["k1".into(), "k2".into()], caps56,
        ).unwrap();
        assert!(ddl_comp.contains("`k1` VARCHAR(95) NOT NULL"));
        assert!(ddl_comp.contains("`k2` VARBINARY(383) NOT NULL"));

        // ALTER TABLE RenameColumn: CHANGE COLUMN on 5.6 vs RENAME COLUMN on 8.0.3+
        let alter_schema = Schema::new(vec![
            Field::new("k", DataType::Utf8View, false),
            with_logical_type(Field::new("old_note", DataType::Utf8View, true), LogicalType::Varchar(64)),
            Field::new("old_cnt", DataType::Int64, false),
        ]);
        let acts = vec![
            ColumnEvolution::AddColumn { field: json_f },
            ColumnEvolution::RenameColumn { from: "old_note".into(), to: "new_note".into() },
            ColumnEvolution::RenameColumn { from: "old_cnt".into(), to: "new_cnt".into() },
        ];
        let stmts56 = render_mysql_alter_table_sql_with_caps(
            "app", "t", Some(&alter_schema), &["k".into()], &acts, caps56,
        ).unwrap();
        assert_eq!(stmts56, vec![
            "ALTER TABLE `app`.`t` ADD COLUMN `doc` LONGTEXT NULL",
            "ALTER TABLE `app`.`t` CHANGE COLUMN `old_note` `new_note` VARCHAR(64) NULL",
            "ALTER TABLE `app`.`t` CHANGE COLUMN `old_cnt` `new_cnt` BIGINT NOT NULL",
        ]);
        let stmts80 = render_mysql_alter_table_sql_with_caps(
            "app", "t", Some(&alter_schema), &["k".into()], &acts, caps80,
        ).unwrap();
        assert_eq!(stmts80, vec![
            "ALTER TABLE `app`.`t` ADD COLUMN `doc` JSON NULL",
            "ALTER TABLE `app`.`t` RENAME COLUMN `old_note` TO `new_note`",
            "ALTER TABLE `app`.`t` RENAME COLUMN `old_cnt` TO `new_cnt`",
        ]);

        // Missing target_schema on 5.6 RenameColumn must return clear error
        let err = render_mysql_alter_table_sql_with_caps(
            "app", "t", None, &["k".into()],
            &[ColumnEvolution::RenameColumn { from: "a".into(), to: "b".into() }],
            caps56,
        ).unwrap_err();
        assert!(err.to_string().contains("CHANGE COLUMN") && err.to_string().contains("target_schema"));
    }

    struct CapsMockExec {
        caps: MysqlServerCapabilities,
        sqls: Vec<String>,
    }

    impl MysqlSqlExecutor for CapsMockExec {
        fn query_mysql(&mut self, sql: &str) -> Result<MysqlQueryResult, MysqlError> {
            self.sqls.push(sql.to_string());
            Ok(MysqlQueryResult::default())
        }
        fn server_capabilities(&self) -> MysqlServerCapabilities { self.caps }
    }

    #[test]
    fn sink_rejects_xa_2pc_fail_closed_on_mysql_56_and_55_before_any_sql() {
        for banner in ["5.5.62", "5.6.51", "5.7.6-m16", "8.0.11-TiDB-v8.1.0"] {
            let mut sink = MysqlTransactionalSink::new(
                CapsMockExec { caps: MysqlServerCapabilities::from_handshake(banner), sqls: Vec::new() },
                TableId::new("app", "orders"),
                vec!["id".into()],
            )
            .with_commit_mode(MysqlCommitMode::Xa2Pc);
            let err = sink.begin_epoch("xa_e1", 1, WriteMode::Upsert).unwrap_err();
            assert!(
                matches!(err, ConnectorError::PreflightRejected(ref m) if m.contains("single_txn_ledger")),
                "expected PreflightRejected for {banner}, got {err:?}"
            );
            assert!(sink.executor().sqls.is_empty(), "must fail closed before executing any SQL on {banner}");
        }

        // MySQL 5.7.7+ allows XA 2PC
        let mut ok_sink = MysqlTransactionalSink::new(
            CapsMockExec { caps: MysqlServerCapabilities::from_handshake("5.7.7"), sqls: Vec::new() },
            TableId::new("app", "orders"),
            vec!["id".into()],
        )
        .with_commit_mode(MysqlCommitMode::Xa2Pc);
        ok_sink.begin_epoch("xa_577_ok", 1, WriteMode::Upsert).unwrap();
        assert!(ok_sink.executor().sqls.iter().any(|s| s == "XA START 'xa_577_ok'"));
    }

    fn write_mock_pkt(s: &mut TcpStream, seq: u8, payload: &[u8]) {
        let n = payload.len();
        s.write_all(&[(n & 0xFF) as u8, ((n >> 8) & 0xFF) as u8, ((n >> 16) & 0xFF) as u8, seq]).unwrap();
        s.write_all(payload).unwrap();
        s.flush().unwrap();
    }

    fn read_mock_pkt(s: &mut TcpStream) -> Option<(u8, Vec<u8>)> {
        let mut hdr = [0u8; 4];
        s.read_exact(&mut hdr).ok()?;
        let len = usize::from(hdr[0]) | (usize::from(hdr[1]) << 8) | (usize::from(hdr[2]) << 16);
        let mut buf = vec![0u8; len];
        if len > 0 { s.read_exact(&mut buf).ok()?; }
        Some((hdr[3], buf))
    }

    fn write_mock_rs(s: &mut TcpStream, cols: &[&str], rows: &[&[&str]]) {
        let mut seq = 1u8;
        write_mock_pkt(s, seq, &[cols.len() as u8]);
        seq += 1;
        for c in cols {
            let mut p = Vec::new();
            for part in [b"def".as_slice(), b"", b"", b"", c.as_bytes(), c.as_bytes()] {
                p.push(part.len() as u8);
                p.extend_from_slice(part);
            }
            p.push(0x0C);
            p.extend_from_slice(&[45, 0, 64, 0, 0, 0, 0xFD, 0, 0, 0, 0, 0]);
            write_mock_pkt(s, seq, &p);
            seq += 1;
        }
        write_mock_pkt(s, seq, &[0xFE, 0, 0, 2, 0]);
        seq += 1;
        for r in rows {
            let mut b = Vec::new();
            for cell in *r {
                b.push(cell.len() as u8);
                b.extend_from_slice(cell.as_bytes());
            }
            write_mock_pkt(s, seq, &b);
            seq += 1;
        }
        write_mock_pkt(s, seq, &[0xFE, 0, 0, 2, 0]);
    }

    fn spawn_banner_mock<F>(banner: &str, mut on_sql: F) -> (u16, Arc<Mutex<Vec<String>>>, thread::JoinHandle<()>)
    where
        F: FnMut(&str, &mut TcpStream) + Send + 'static,
    {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let banner = banner.to_string();
        let seen = Arc::new(Mutex::new(Vec::new()));
        let seen_s = Arc::clone(&seen);
        let h = thread::spawn(move || {
            let Ok((mut s, _)) = listener.accept() else { return };
            let mut hs = vec![10u8];
            hs.extend_from_slice(banner.as_bytes()); hs.push(0);
            hs.extend_from_slice(&1u32.to_le_bytes());
            hs.extend_from_slice(b"12345678\0");
            hs.extend_from_slice(&0xF7FFu16.to_le_bytes()); hs.push(45);
            hs.extend_from_slice(&0x0002u16.to_le_bytes());
            hs.extend_from_slice(&0x0008u16.to_le_bytes()); hs.push(21);
            hs.extend_from_slice(&[0u8; 10]); hs.extend_from_slice(b"123456789012\0");
            hs.extend_from_slice(b"mysql_native_password\0");
            write_mock_pkt(&mut s, 0, &hs);
            let Some((cseq, _)) = read_mock_pkt(&mut s) else { return };
            write_mock_pkt(&mut s, cseq.wrapping_add(1), &[0, 0, 0, 2, 0, 0, 0]);
            while let Some((_, pkt)) = read_mock_pkt(&mut s) {
                if pkt.first() != Some(&0x03) { break; }
                let sql = String::from_utf8_lossy(&pkt[1..]).into_owned();
                seen_s.lock().unwrap().push(sql.clone());
                if sql == "SELECT @@sql_mode" {
                    write_mock_rs(&mut s, &["@@sql_mode"], &[&["STRICT_TRANS_TABLES"]]);
                } else {
                    on_sql(&sql, &mut s);
                }
            }
        });
        (port, seen, h)
    }

    #[test]
    fn wire_doctor_and_fence_dispatch_mysql55_mysql56_and_mysql84() {
        // 1) Doctor rejects Xa2Pc on MySQL 5.6.51 with WL#7194 explanation
        let (p56, _, h56) = spawn_banner_mock("5.6.51", |sql, s| match sql {
            "SELECT @@read_only" => write_mock_rs(s, &["ro"], &[&["0"]]),
            _ => write_mock_pkt(s, 1, &[0, 0, 0, 2, 0, 0, 0]),
        });
        let mut checks = Vec::new();
        check_mysql_sink_cloud(
            "127.0.0.1", p56, "root", None, Some("app"), MysqlSinkCommitMode::Xa2Pc,
            2_000, 2_000, None, &mut checks, &|s| s,
        );
        let xa = checks.iter().find(|c| c.name == "sink.mysql.xa_2pc").unwrap();
        assert_eq!(xa.status, DoctorStatus::Fail);
        assert!(xa.detail.contains("5.7.7") && xa.detail.contains("WL#7194"));
        assert!(xa.fix_sql.as_deref().unwrap().contains("single_txn_ledger"));
        h56.join().unwrap();

        // 2) Fence on MySQL 5.5.62 directly queries @@binlog_format (not @@binlog_row_image) and SHOW MASTER STATUS
        let (p55, seen55, h55) = spawn_banner_mock("5.5.62", |sql, s| match sql {
            "SELECT @@binlog_format" => write_mock_rs(s, &["f"], &[&["ROW"]]),
            "SELECT COUNT(*) FROM information_schema.innodb_trx" => write_mock_rs(s, &["c"], &[&["0"]]),
            "SHOW MASTER STATUS" => write_mock_rs(s, &["File", "Position"], &[&["mysql-bin.000001", "107"]]),
            q if q.contains("binlog_row_image") || q == "SHOW BINARY LOG STATUS" => {
                panic!("MySQL 5.5 fence must not send '{q}'")
            }
            _ => write_mock_pkt(s, 1, &[0, 0, 0, 2, 0, 0, 0]),
        });
        let c55 = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", p55, "u", None)).unwrap();
        assert_eq!(c55.server_capabilities().version, (5, 5, 62));
        let mut st55 = MysqlBinlogStream::new(c55, 10, MysqlBinlogCursor::default());
        st55.fence_cursor().unwrap();
        assert_eq!(st55.cursor().file, "mysql-bin.000001");
        assert_eq!(st55.cursor().pos, 107);
        drop(st55);
        h55.join().unwrap();
        assert!(seen55.lock().unwrap().iter().any(|q| q == "SHOW MASTER STATUS"));

        // 3) Fence on MySQL 8.4.3 directly dispatches SHOW BINARY LOG STATUS (never SHOW MASTER STATUS)
        let (p84, seen84, h84) = spawn_banner_mock("8.4.3", |sql, s| match sql {
            "SELECT @@binlog_format, @@binlog_row_image" => write_mock_rs(s, &["f", "i"], &[&["ROW", "FULL"]]),
            "SELECT COUNT(*) FROM information_schema.innodb_trx" => write_mock_rs(s, &["c"], &[&["0"]]),
            "SHOW BINARY LOG STATUS" => write_mock_rs(s, &["File", "Position"], &[&["binlog.000004", "4096"]]),
            "SHOW MASTER STATUS" => panic!("MySQL 8.4 fence must dispatch SHOW BINARY LOG STATUS directly"),
            _ => write_mock_pkt(s, 1, &[0, 0, 0, 2, 0, 0, 0]),
        });
        let c84 = MysqlWireClient::connect(&MysqlClientConfig::new("127.0.0.1", p84, "u", None)).unwrap();
        assert!(c84.server_capabilities().uses_binary_log_status);
        let mut st84 = MysqlBinlogStream::new(c84, 11, MysqlBinlogCursor::default());
        st84.fence_cursor().unwrap();
        assert_eq!(st84.cursor().file, "binlog.000004");
        assert_eq!(st84.cursor().pos, 4096);
        drop(st84);
        h84.join().unwrap();
        assert!(seen84.lock().unwrap().iter().any(|q| q == "SHOW BINARY LOG STATUS"));
    }
}
