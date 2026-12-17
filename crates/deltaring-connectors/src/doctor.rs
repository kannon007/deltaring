//! Live Database & Environment Preflight Inspector (`deltaring doctor <job.yaml>`, `B6.2`).

use std::fs;

use deltaring_connector::{
    normalize_table_spec, plan_sink_table_schema, preflight_validate_pipeline, redact_secrets,
    run_local_doctor_checks, CasePolicy, DoctorCheck, DoctorReport, JobSpec, NamespaceFilter,
    SinkConfig, SourceConfig, TableSpec,
};
#[cfg(feature = "postgres")]
use deltaring_connector::PgSinkCommitMode;

use crate::factory::{open_batch_source, open_table_sink};

/// Runs live preflight checks against local disk + real source & sink endpoints, returning
/// structured pass/warn/fail items with copy-pasteable SQL fixes.
pub fn run_doctor_checks(spec: &JobSpec) -> DoctorReport {
    let mut checks = run_local_doctor_checks(spec);
    let secrets = spec.secret_values();
    let scrub = |msg: String| redact_secrets(&msg, &secrets);

    if let Err(e) = spec.validate() {
        checks.push(DoctorCheck::fail("spec.validate", scrub(e.to_string()), None));
        return DoctorReport::from_checks(spec.name.clone(), checks);
    }
    checks.push(DoctorCheck::pass("spec.validate", "job specification syntax & bounds valid"));

    let mut discovered_tables: Vec<TableSpec> = Vec::new();
    let pipeline_id = spec.resolved_pipeline_id();
    let mut source_caps = None;

    match &spec.source {
        #[cfg(feature = "postgres")]
        SourceConfig::Postgres {
            host, port, user, password, database, slot_name, publication, create_slot,
            connect_timeout_ms, io_timeout_ms, tls, ..
        } => crate::doctor_db::check_pg_source(
            spec, host, *port, user, password.as_ref().map(|p| p.as_str()), database,
            slot_name.as_deref(), publication.as_deref(), *create_slot,
            *connect_timeout_ms, *io_timeout_ms, tls.as_ref(), &mut checks, &scrub,
        ),
        #[cfg(feature = "mysql")]
        SourceConfig::Mysql {
            host, port, user, password, database, connect_timeout_ms, io_timeout_ms, tls, ..
        } => crate::doctor_db::check_mysql_source(
            spec, host, *port, user, password.as_ref().map(|p| p.as_str()), database.as_deref(),
            *connect_timeout_ms, *io_timeout_ms, tls.as_ref(), &mut checks, &scrub,
        ),
        SourceConfig::Iceberg { path, s3, namespace, table, .. } => {
            if s3.is_some() {
                checks.push(DoctorCheck::pass("source.iceberg.s3", format!("S3 Iceberg source '{namespace}.{table}' configured")));
            } else if path.join("metadata").is_dir() {
                checks.push(DoctorCheck::pass(
                    "source.iceberg",
                    format!("Iceberg table '{namespace}.{table}' metadata found at {}", path.display()),
                ));
            } else {
                checks.push(DoctorCheck::fail(
                    "source.iceberg",
                    format!("missing Iceberg metadata/ directory at {}", path.display()),
                    None,
                ));
            }
        }
        #[cfg(feature = "kafka")]
        SourceConfig::Kafka { .. } => crate::kafka::factory_wiring::check_kafka_source_doctor(&spec.source, &mut checks, &scrub),
        SourceConfig::Oracle(_)
        | SourceConfig::Mssql(_)
        | SourceConfig::Mongodb(_)
        | SourceConfig::Sidecar(_) => crate::doctor_db::check_m3_source(spec, &mut checks, &scrub),
        #[allow(unreachable_patterns)]
        _ => {}
    }

    match open_batch_source(&spec.source, pipeline_id) {
        Ok(mut src) => {
            source_caps = Some(src.capabilities());
            let ns_filter = NamespaceFilter { catalog: None, namespaces: spec.tables.namespaces.clone() };
            match src.list_tables(&ns_filter) {
                Ok(ids) => {
                    let matched: Vec<_> = ids.into_iter().filter(|t| spec.tables.matches(t)).collect();
                    if matched.is_empty() {
                        checks.push(DoctorCheck::fail(
                            "source.tables",
                            "no source tables matched tables filter",
                            None,
                        ));
                    } else {
                        for id in matched {
                            match src.table_spec(&id) {
                                Ok(ts) => {
                                    if ts.pk_columns.is_empty() && spec.write_mode.0.eq_ignore_ascii_case("upsert") {
                                        checks.push(DoctorCheck::warn(
                                            format!("source.pk.{}", ts.id.qualified_name()),
                                            "table has no primary key; upsert requires PK",
                                            Some(format!(
                                                "ALTER TABLE {}.{} ADD PRIMARY KEY (<pk_col>);",
                                                ts.id.namespace, ts.id.name
                                            )),
                                        ));
                                    }
                                    discovered_tables.push(ts);
                                }
                                Err(e) => checks.push(DoctorCheck::fail(
                                    format!("source.table_spec.{id}"),
                                    scrub(e.to_string()),
                                    None,
                                )),
                            }
                        }
                        checks.push(DoctorCheck::pass(
                            "source.tables",
                            format!("discovered {} matched source table(s)", discovered_tables.len()),
                        ));
                    }
                }
                Err(e) => checks.push(DoctorCheck::fail("source.list_tables", scrub(e.to_string()), None)),
            }
        }
        Err(e) => checks.push(DoctorCheck::fail("source.connect", scrub(e.to_string()), None)),
    }

    check_sink(spec, &discovered_tables, source_caps, pipeline_id, &mut checks, &scrub);
    DoctorReport::from_checks(spec.name.clone(), checks)
}

fn check_sink(
    spec: &JobSpec,
    tables: &[TableSpec],
    source_caps: Option<deltaring_connector::SourceCapabilities>,
    pipeline_id: u32,
    checks: &mut Vec<DoctorCheck>,
    scrub: &dyn Fn(String) -> String,
) {
    match &spec.sink {
        #[cfg(feature = "postgres")]
        SinkConfig::Postgres {
            host, port, user, password, database, commit_mode, connect_timeout_ms, io_timeout_ms, tls, ..
        } if *commit_mode == PgSinkCommitMode::Prepared2Pc => crate::doctor_db::check_pg_sink_2pc(
            host, *port, user, password.as_ref().map(|p| p.as_str()), database,
            *connect_timeout_ms, *io_timeout_ms, tls.as_ref(), checks,
        ),
        SinkConfig::Iceberg { path, s3, .. } => {
            if s3.is_some() {
                checks.push(DoctorCheck::pass("sink.iceberg.s3", "S3 Iceberg sink configured"));
            } else {
                match fs::create_dir_all(path) {
                    Ok(()) => checks.push(DoctorCheck::pass("sink.iceberg.path", format!("writable: {}", path.display()))),
                    Err(e) => checks.push(DoctorCheck::fail("sink.iceberg.path", scrub(e.to_string()), None)),
                }
            }
        }
        #[cfg(feature = "olap")]
        SinkConfig::Clickhouse(c) => crate::doctor_db::check_clickhouse_sink(c, tables, spec, checks, scrub),
        #[cfg(feature = "kafka")]
        SinkConfig::Kafka { .. } => crate::kafka::factory_wiring::check_kafka_sink_doctor(&spec.sink, checks, scrub),
        SinkConfig::Oracle(_)
        | SinkConfig::Mssql(_)
        | SinkConfig::Mongodb(_)
        | SinkConfig::Sidecar(_) => crate::doctor_db::check_m3_sink(spec, checks, scrub),
        _ => {}
    }

    let Ok(write_mode) = spec.write_mode.parse_write_mode() else { return };
    for tspec in tables {
        let target_tbl = spec.sink.target_table_for(&tspec.id);
        match open_table_sink(&spec.sink, &target_tbl, &tspec.pk_columns, pipeline_id) {
            Ok(mut sink) => {
                let sink_caps = deltaring_connector::SinkSchemaAdmin::capabilities(&*sink);
                if let Some(sc) = source_caps {
                    if let Err(e) = preflight_validate_pipeline(
                        sc, sink_caps, tspec, &write_mode, spec.read_mode.is_streaming(), spec.sink.require_exact_once(),
                    ) {
                        checks.push(DoctorCheck::fail(
                            format!("sink.preflight.{}", target_tbl.qualified_name()),
                            scrub(e.to_string()),
                            None,
                        ));
                    }
                }
                match sink.inspect_table(&target_tbl) {
                    Ok(Some(existing)) => {
                        let cs = sink_caps.case_sensitive_identifiers;
                        let chk = if cs {
                            plan_sink_table_schema(
                                Some(existing.schema.as_ref()),
                                tspec.schema.as_ref(),
                                &tspec.pk_columns,
                                spec.sink.drop_policy(),
                                true,
                            )
                        } else {
                            normalize_table_spec(&existing, CasePolicy::Lowercase, false).and_then(|ex| {
                                normalize_table_spec(tspec, CasePolicy::Lowercase, false).and_then(|des| {
                                    plan_sink_table_schema(
                                        Some(ex.schema.as_ref()),
                                        des.schema.as_ref(),
                                        &des.pk_columns,
                                        spec.sink.drop_policy(),
                                        false,
                                    )
                                })
                            })
                        };
                        match chk {
                            Ok(_) => checks.push(DoctorCheck::pass(
                                format!("sink.schema.{}", target_tbl.qualified_name()),
                                "live sink table schema compatible",
                            )),
                            Err(e) => checks.push(DoctorCheck::fail(
                                format!("sink.schema.{}", target_tbl.qualified_name()),
                                scrub(e.to_string()),
                                None,
                            )),
                        }
                    }
                    Ok(None) => checks.push(DoctorCheck::pass(
                        format!("sink.schema.{}", target_tbl.qualified_name()),
                        "target table will be auto-created on first run",
                    )),
                    Err(e) => checks.push(DoctorCheck::fail(
                        format!("sink.inspect.{}", target_tbl.qualified_name()),
                        scrub(e.to_string()),
                        None,
                    )),
                }
            }
            Err(e) => checks.push(DoctorCheck::fail(
                format!("sink.connect.{}", target_tbl.qualified_name()),
                scrub(e.to_string()),
                None,
            )),
        }
    }
}
