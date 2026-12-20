//! Rust source emission & composite state schema helpers for `deltaring eject`.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use deltaring_core::deterministic_hash64;
use deltaring_ring::OperatorStateSchema;

/// Combines per-stage [`OperatorStateSchema`] fingerprints for a multi-stage ejected cartridge.
pub fn combine_ejected_state_schemas(
    pipeline_name: &str,
    stages: &[Option<OperatorStateSchema>],
) -> Option<OperatorStateSchema> {
    if stages.len() == 1 {
        return stages[0].clone();
    }
    let stateful: Vec<(usize, &OperatorStateSchema)> = stages
        .iter()
        .enumerate()
        .filter_map(|(i, s)| s.as_ref().map(|sig| (i, sig)))
        .collect();
    if stateful.is_empty() {
        return None;
    }
    let mut key_columns = Vec::new();
    let mut state_columns = Vec::new();
    let mut hash_buf = Vec::new();
    for (idx, sig) in &stateful {
        for k in &sig.key_columns {
            key_columns.push(format!("s{idx}:{k}"));
        }
        for c in &sig.state_columns {
            state_columns.push(format!("s{idx}:{c}"));
        }
        hash_buf.extend_from_slice(&(*idx as u32).to_le_bytes());
        hash_buf.extend_from_slice(&(sig.operator_kind.len() as u32).to_le_bytes());
        hash_buf.extend_from_slice(sig.operator_kind.as_bytes());
        hash_buf.extend_from_slice(&sig.config_compat_hash.to_le_bytes());
    }
    Some(OperatorStateSchema {
        slot_id: 0,
        operator_kind: format!("ejected:{pipeline_name}"),
        key_columns,
        state_columns,
        config_compat_hash: deterministic_hash64(&hash_buf),
    })
}

fn format_str_slice(cols: &BTreeSet<String>) -> String {
    cols.iter().map(|c| format!("{c:?}")).collect::<Vec<_>>().join(", ")
}

pub(crate) fn write_contract_const(
    out: &mut String,
    name: &str,
    read_columns: &BTreeSet<String>,
    write_columns: &BTreeSet<String>,
    is_associative: bool,
    is_deterministic: bool,
) {
    let reads = format_str_slice(read_columns);
    let writes = format_str_slice(write_columns);
    writeln!(
        out,
        "/// Static grey-box contract for the ejected pipeline cartridge.\n\
         pub const CONTRACT: CartridgeContract = CartridgeContract {{\n\
         \x20   name: {name:?},\n\
         \x20   read_columns: &[{reads}],\n\
         \x20   write_columns: &[{writes}],\n\
         \x20   is_associative: {is_associative},\n\
         \x20   is_deterministic: {is_deterministic},\n\
         }};\n"
    )
    .expect("fmt");
}

pub(crate) fn write_trait_impl(out: &mut String, struct_name: &str, stage_count: usize) {
    let batch_binding = if stage_count > 1 { "mut batch" } else { "batch" };
    let cancel_expr = (0..stage_count)
        .map(|i| format!("self.stage_{i}.enable_intra_batch_zset_cancel()"))
        .collect::<Vec<_>>()
        .join(" || ");
    let state_sig_expr = if stage_count == 1 {
        "self.stage_0.state_schema_signature()".to_string()
    } else {
        let items = (0..stage_count)
            .map(|i| format!("self.stage_{i}.state_schema_signature()"))
            .collect::<Vec<_>>()
            .join(", ");
        format!("combine_ejected_state_schemas(CONTRACT.name, &[{items}])")
    };
    writeln!(
        out,
        "impl OperatorCartridge for {struct_name} {{\n\
         \x20   fn contract(&self) -> CartridgeContract {{\n\
         \x20       CONTRACT.clone()\n\
         \x20   }}\n\n\
         \x20   fn enable_intra_batch_zset_cancel(&self) -> bool {{\n\
         \x20       {cancel_expr}\n\
         \x20   }}\n\n\
         \x20   fn state_schema_signature(&self) -> Option<OperatorStateSchema> {{\n\
         \x20       {state_sig_expr}\n\
         \x20   }}\n\n\
         \x20   fn process(\n\
         \x20       &mut self,\n\
         \x20       ctx: &mut EvalContext,\n\
         \x20       {batch_binding}: DeltaBatch,\n\
         \x20       state: &mut VNodeState,\n\
         \x20   ) -> Result<DeltaBatch, CoreError> {{"
    )
    .expect("fmt");
    if stage_count == 1 {
        writeln!(out, "        self.stage_0.process(ctx, batch, state)").expect("fmt");
    } else {
        for i in 0..(stage_count - 1) {
            writeln!(out, "        batch = self.stage_{i}.process(ctx, batch, state.slot_mut({i}))?;").expect("fmt");
        }
        let last = stage_count - 1;
        writeln!(out, "        self.stage_{last}.process(ctx, batch, state.slot_mut({last}))").expect("fmt");
    }
    writeln!(
        out,
        "    }}\n\n\
         \x20   fn on_watermark(\n\
         \x20       &mut self,\n\
         \x20       ctx: &mut EvalContext,\n\
         \x20       watermark_ts: i64,\n\
         \x20       vnode_id: u16,\n\
         \x20       state: &mut VNodeState,\n\
         \x20   ) -> Result<Vec<DeltaBatch>, CoreError> {{"
    )
    .expect("fmt");
    if stage_count == 1 {
        writeln!(out, "        self.stage_0.on_watermark(ctx, watermark_ts, vnode_id, state)").expect("fmt");
    } else {
        writeln!(out, "        let mut all_out = Vec::new();").expect("fmt");
        for i in 0..stage_count {
            if i + 1 < stage_count {
                writeln!(out, "        for mut batch in self.stage_{i}.on_watermark(ctx, watermark_ts, vnode_id, state.slot_mut({i}))? {{").expect("fmt");
                for next in (i + 1)..stage_count {
                    writeln!(out, "            batch = self.stage_{next}.process(ctx, batch, state.slot_mut({next}))?;").expect("fmt");
                }
                writeln!(out, "            all_out.push(batch);\n        }}").expect("fmt");
            } else {
                writeln!(out, "        all_out.extend(self.stage_{i}.on_watermark(ctx, watermark_ts, vnode_id, state.slot_mut({i}))?);").expect("fmt");
            }
        }
        writeln!(out, "        Ok(all_out)").expect("fmt");
    }
    writeln!(out, "    }}\n}}").expect("fmt");
}

const RESERVED_STRUCT_NAMES: &[&str] = &[
    "OperatorCartridge",
    "CausalVwapCartridge",
    "MinVolumeFilterCartridge",
    "VectorProjectFilterCartridge",
    "PkDeduplicateUpsertCartridge",
    "StringViewJsonExtractCartridge",
    "ScdType2Cartridge",
    "StreamJoinCartridge",
    "CausalAsOfJoinCartridge",
    "EventTimeWindowCartridge",
    "OnlineMomentsFaerCartridge",
    "MultiTableRegexRouter",
    "PrivacyMaskCartridge",
];

/// Sanitizes an arbitrary pipeline name into an UpperCamelCase Rust struct ending with `Cartridge`.
pub(crate) fn to_cartridge_struct_name(raw: &str) -> String {
    let mut name = String::new();
    for part in raw.split(|c: char| !c.is_ascii_alphanumeric()).filter(|p| !p.is_empty()) {
        let mut chars = part.chars();
        if let Some(first) = chars.next() {
            name.push(first.to_ascii_uppercase());
            name.extend(chars.map(|ch| ch.to_ascii_lowercase()));
        }
    }
    if name.is_empty() || name.as_bytes()[0].is_ascii_digit() {
        name.insert_str(0, "Pipeline");
    }
    if !name.ends_with("Cartridge") {
        name.push_str("Cartridge");
    }
    if RESERVED_STRUCT_NAMES.contains(&name.as_str()) {
        name.insert_str(0, "Ejected");
    }
    name
}
