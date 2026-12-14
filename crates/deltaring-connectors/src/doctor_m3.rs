//! M3 Slice 1 Live Doctor Checks (`oracle`, `mssql`, `mongodb`, `sidecar`).

use std::path::Path;
#[cfg(feature = "mongodb")]
use std::time::Duration;

use deltaring_connector::{DoctorCheck, JobSpec, SinkConfig, SourceConfig};

fn check_sidecar_bin_exists(name: &str, bin: &str, checks: &mut Vec<DoctorCheck>) {
    if Path::new(bin).is_file() {
        checks.push(DoctorCheck::pass(name, format!("sidecar binary found at '{bin}'")));
    } else if !bin.contains(std::path::MAIN_SEPARATOR) && !bin.contains('/') {
        checks.push(DoctorCheck::warn(name, format!("sidecar binary '{bin}' will be resolved via PATH"), None));
    } else {
        checks.push(DoctorCheck::fail(name, format!("sidecar binary not found at '{bin}'"), None));
    }
}

#[allow(unused_variables)]
pub(crate) fn check_m3_source(spec: &JobSpec, checks: &mut Vec<DoctorCheck>, scrub: &dyn Fn(String) -> String) {
    match &spec.source {
        SourceConfig::Oracle(c) => match c.sidecar_bin.as_deref() {
            Some(bin) => check_sidecar_bin_exists("source.oracle.sidecar_bin", bin, checks),
            None => checks.push(DoctorCheck::fail("source.oracle.sidecar_bin", "source.oracle requires sidecar_bin for C ADBC isolation", None)),
        },
        SourceConfig::Mssql(c) => {
            match c.sidecar_bin.as_deref() {
                Some(bin) => check_sidecar_bin_exists("source.mssql.sidecar_bin", bin, checks),
                None => checks.push(DoctorCheck::fail("source.mssql.sidecar_bin", "source.mssql requires sidecar_bin for C ADBC isolation", None)),
            }
            if c.snapshot_isolation {
                let db = c.database.as_deref().unwrap_or("<db>");
                checks.push(DoctorCheck::pass(
                    "source.mssql.snapshot_isolation",
                    format!("SNAPSHOT isolation enabled (snapshot_parallelism clamped to 1); ensure ALTER DATABASE [{db}] SET ALLOW_SNAPSHOT_ISOLATION ON;"),
                ));
            }
        }
        SourceConfig::Sidecar(c) => check_sidecar_bin_exists("source.sidecar.program", &c.program, checks),
        #[cfg(feature = "mongodb")]
        SourceConfig::Mongodb(c) => {
            if let Ok(bin) = crate::factory_m3::resolve_mongo_sidecar_bin(c.sidecar_bin.as_deref()) {
                check_sidecar_bin_exists("source.mongodb.sidecar_bin", &bin, checks);
            }
            let mut wcfg = crate::mongodb::MongoWireConfig::new(&c.host, c.port);
            wcfg.username.clone_from(&c.user);
            wcfg.password = c.password.as_ref().map(|p| p.as_str().to_string());
            wcfg.auth_source.clone_from(&c.auth_source);
            wcfg.connect_timeout = Duration::from_millis(c.connect_timeout_ms.max(100));
            wcfg.io_timeout = Duration::from_millis(c.io_timeout_ms.max(100));
            match crate::mongodb::MongoWireClient::connect(&wcfg) {
                Ok(client) => {
                    checks.push(DoctorCheck::pass("source.mongodb.connect", format!("connected to {}:{}/{}", c.host, c.port, c.database)));
                    if spec.read_mode.is_streaming() {
                        if let Some(rs) = client.replica_set_name() {
                            checks.push(DoctorCheck::pass("source.mongodb.replica_set", format!("replica set '{rs}' active for Change Streams")));
                        } else {
                            checks.push(DoctorCheck::fail(
                                "source.mongodb.replica_set",
                                "standalone mongod does not support Change Streams",
                                Some("mongod --replSet rs0 && mongosh --eval 'rs.initiate()'".into()),
                            ));
                        }
                        if let Ok(wm) = spec.write_mode.parse_write_mode() {
                            let mode = match c.schema_mode {
                                deltaring_connector::MongoSchemaModeSpec::RawDocument => crate::mongodb::MongoSchemaMode::RawDocument,
                                deltaring_connector::MongoSchemaModeSpec::ControlledFlatten => {
                                    crate::mongodb::MongoSchemaMode::ControlledFlatten { max_expanded_columns: c.max_expanded_columns }
                                }
                            };
                            let sink_caps = deltaring_connector::sink_capabilities_for_config(&spec.sink, true);
                            match crate::mongodb::validate_mongo_cdc_preflight_for_target(
                                c.full_document_update_lookup, mode, spec.read_mode.into_read_mode(), &wm, sink_caps, matches!(spec.sink, SinkConfig::Mongodb(_)),
                            ) {
                                Ok(()) => checks.push(DoctorCheck::pass("source.mongodb.update_lookup", "Change Stream updateLookup/schema preflight valid")),
                                Err(e) => checks.push(DoctorCheck::fail("source.mongodb.update_lookup", scrub(e.to_string()), None)),
                            }
                        }
                    }
                }
                Err(e) => checks.push(DoctorCheck::fail("source.mongodb.connect", scrub(e.to_string()), None)),
            }
        }
        _ => {}
    }
}

#[allow(unused_variables)]
pub(crate) fn check_m3_sink(spec: &JobSpec, checks: &mut Vec<DoctorCheck>, scrub: &dyn Fn(String) -> String) {
    match &spec.sink {
        SinkConfig::Oracle(c) => match c.sidecar_bin.as_deref() {
            Some(bin) => check_sidecar_bin_exists("sink.oracle.sidecar_bin", bin, checks),
            None => checks.push(DoctorCheck::fail("sink.oracle.sidecar_bin", "sink.oracle requires sidecar_bin", None)),
        },
        SinkConfig::Mssql(c) => match c.sidecar_bin.as_deref() {
            Some(bin) => check_sidecar_bin_exists("sink.mssql.sidecar_bin", bin, checks),
            None => checks.push(DoctorCheck::fail("sink.mssql.sidecar_bin", "sink.mssql requires sidecar_bin", None)),
        },
        SinkConfig::Sidecar(c) => check_sidecar_bin_exists("sink.sidecar.program", &c.program, checks),
        #[cfg(feature = "mongodb")]
        SinkConfig::Mongodb(c) => {
            if let Ok(bin) = crate::factory_m3::resolve_mongo_sidecar_bin(c.sidecar_bin.as_deref()) {
                check_sidecar_bin_exists("sink.mongodb.sidecar_bin", &bin, checks);
            }
            let mut wcfg = crate::mongodb::MongoWireConfig::new(&c.host, c.port);
            wcfg.username.clone_from(&c.user);
            wcfg.password = c.password.as_ref().map(|p| p.as_str().to_string());
            wcfg.auth_source.clone_from(&c.auth_source);
            wcfg.connect_timeout = Duration::from_millis(c.connect_timeout_ms.max(100));
            wcfg.io_timeout = Duration::from_millis(c.io_timeout_ms.max(100));
            match crate::mongodb::MongoWireClient::connect(&wcfg) {
                Ok(_) => checks.push(DoctorCheck::pass("sink.mongodb.connect", format!("connected to {}:{}/{}", c.host, c.port, c.database))),
                Err(e) => checks.push(DoctorCheck::fail("sink.mongodb.connect", scrub(e.to_string()), None)),
            }
        }
        _ => {}
    }
}
