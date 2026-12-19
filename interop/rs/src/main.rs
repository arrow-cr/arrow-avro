use std::env;
use std::fs;
use std::path::{Path, PathBuf};

use anyhow::{anyhow, bail, Context, Result};
use apache_avro::types::{Record, Value as AvroValue};
use apache_avro::{Codec, DeflateSettings, Reader, Schema, Writer};
use serde_json::{json, Value as JsonValue};

const RUST_AVRO_SCHEMA_JSON: &str = r#"{
  "type": "record",
  "name": "InteropRow",
  "fields": [
    {"name": "id", "type": "long"},
    {"name": "name", "type": "string"},
    {"name": "score", "type": ["null", "double"]},
    {"name": "active", "type": "boolean"},
    {"name": "tags", "type": {"type": "array", "items": "string"}}
  ]
}"#;

fn json_semantic_eq(actual: &JsonValue, expected: &JsonValue) -> bool {
    match (actual, expected) {
        (JsonValue::Null, JsonValue::Null) => true,
        (JsonValue::Bool(a), JsonValue::Bool(b)) => a == b,
        (JsonValue::String(a), JsonValue::String(b)) => a == b,
        (JsonValue::Number(a), JsonValue::Number(b)) => {
            if a == b {
                return true;
            }
            if let (Some(ai), Some(bi)) = (a.as_i64(), b.as_i64()) {
                return ai == bi;
            }
            if let (Some(au), Some(bu)) = (a.as_u64(), b.as_u64()) {
                return au == bu;
            }
            if let (Some(af), Some(bf)) = (a.as_f64(), b.as_f64()) {
                if af == bf {
                    return true;
                }
                let diff = (af - bf).abs();
                let scale = af.abs().max(bf.abs()).max(1.0);
                return diff <= 1e-12 * scale;
            }
            false
        }
        (JsonValue::Array(a), JsonValue::Array(b)) => {
            a.len() == b.len() && a.iter().zip(b.iter()).all(|(x, y)| json_semantic_eq(x, y))
        }
        (JsonValue::Object(a), JsonValue::Object(b)) => {
            if a.len() != b.len() {
                return false;
            }
            a.iter()
                .all(|(k, v)| b.get(k).is_some_and(|bv| json_semantic_eq(v, bv)))
        }
        _ => false,
    }
}

fn avro_value_to_json(val: &AvroValue) -> JsonValue {
    match val {
        AvroValue::Null => JsonValue::Null,
        AvroValue::Boolean(b) => json!(b),
        AvroValue::Int(i) => json!(i),
        AvroValue::Long(l) => json!(l),
        AvroValue::Float(f) => json!(f),
        AvroValue::Double(d) => json!(d),
        AvroValue::Bytes(b) | AvroValue::Fixed(_, b) => {
            json!(b.iter().map(|x| format!("{x:02x}")).collect::<String>())
        }
        AvroValue::String(s) | AvroValue::Enum(_, s) => json!(s),
        AvroValue::Union(_, inner) => avro_value_to_json(inner),
        AvroValue::Array(items) => {
            JsonValue::Array(items.iter().map(avro_value_to_json).collect())
        }
        AvroValue::Map(map) => {
            let mut m = serde_json::Map::new();
            for (k, v) in map {
                m.insert(k.clone(), avro_value_to_json(v));
            }
            JsonValue::Object(m)
        }
        AvroValue::Record(fields) => {
            let mut m = serde_json::Map::new();
            for (k, v) in fields {
                m.insert(k.clone(), avro_value_to_json(v));
            }
            JsonValue::Object(m)
        }
        other => json!(format!("{other:?}")),
    }
}

fn write_rust_avro_file(
    path: &Path,
    schema: &Schema,
    codec: Codec,
    row_count: usize,
) -> Result<Vec<JsonValue>> {
    let mut writer = Writer::with_codec(schema, Vec::new(), codec)
        .map_err(|e| anyhow!("apache_avro Writer::with_codec failed: {e}"))?;
    let mut expected_rows = Vec::with_capacity(row_count);

    for i in 0..row_count {
        let id = if i == 0 {
            0_i64
        } else if i == 1 {
            -42_i64
        } else {
            (i as i64) * 10
        };
        let name = if i % 25 == 0 {
            format!("row_{i}_héllo")
        } else {
            format!("item_{i:04}")
        };
        let score: Option<f64> = if i % 3 == 0 {
            None
        } else {
            Some(((i as f64) * 1.25) - 10.5)
        };
        let active = i % 2 == 0;
        let tags: Vec<String> = match i % 4 {
            0 => vec![],
            1 => vec![format!("t{}", i % 7)],
            2 => vec!["alpha".to_string(), "beta".to_string()],
            _ => vec![
                "prod".to_string(),
                format!("shard-{}", i % 5),
                "v2".to_string(),
            ],
        };

        let mut rec = Record::new(schema).ok_or_else(|| anyhow!("failed to create Avro Record"))?;
        rec.put("id", id);
        rec.put("name", name.clone());
        rec.put(
            "score",
            match score {
                None => AvroValue::Union(0, Box::new(AvroValue::Null)),
                Some(v) => AvroValue::Union(1, Box::new(AvroValue::Double(v))),
            },
        );
        rec.put("active", active);
        rec.put(
            "tags",
            AvroValue::Array(tags.iter().map(|s| AvroValue::String(s.clone())).collect()),
        );
        writer
            .append_value(rec)
            .map_err(|e| anyhow!("append row {i} failed: {e}"))?;

        expected_rows.push(json!({
            "id": id,
            "name": name,
            "score": score,
            "active": active,
            "tags": tags
        }));
    }

    let bytes = writer
        .into_inner()
        .map_err(|e| anyhow!("avro writer into_inner failed: {e}"))?;
    fs::write(path, &bytes).with_context(|| format!("writing {}", path.display()))?;

    let reader = Reader::new(&bytes[..])
        .map_err(|e| anyhow!("self-check Reader::new on {} failed: {e}", path.display()))?;
    let mut read_count = 0usize;
    for row in reader {
        row.map_err(|e| anyhow!("self-check decode failed: {e}"))?;
        read_count += 1;
    }
    if read_count != row_count {
        bail!("self-check row count mismatch: expected {row_count}, got {read_count}");
    }
    Ok(expected_rows)
}

fn verify_crystal_avro_file(path: &Path) -> Result<JsonValue> {
    let fname = path
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or("unknown");
    let bytes = fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    let reader = Reader::new(&bytes[..])
        .map_err(|e| anyhow!("{fname}: apache_avro::Reader::new failed: {e}"))?;

    let schema_json = reader.writer_schema().canonical_form();
    let mut rows = Vec::new();
    let mut null_fields_seen = 0usize;
    let mut nested_records_seen = 0usize;

    for (idx, item) in reader.enumerate() {
        let val = item.map_err(|e| anyhow!("{fname}: failed decoding row {idx}: {e}"))?;
        if let AvroValue::Record(ref fields) = val {
            for (_k, v) in fields {
                match v {
                    AvroValue::Null => null_fields_seen += 1,
                    AvroValue::Union(_, inner) => match inner.as_ref() {
                        AvroValue::Null => null_fields_seen += 1,
                        AvroValue::Record(_) => nested_records_seen += 1,
                        _ => {}
                    },
                    AvroValue::Record(_) => nested_records_seen += 1,
                    _ => {}
                }
            }
        }
        rows.push(avro_value_to_json(&val));
    }

    if rows.is_empty() {
        bail!("{fname}: decoded 0 rows");
    }

    if fname == "crystal_iceberg_manifest_list.avro" {
        for (idx, r) in rows.iter().enumerate() {
            let obj = r
                .as_object()
                .ok_or_else(|| anyhow!("{fname} row {idx}: expected object"))?;
            for req in [
                "manifest_path",
                "manifest_length",
                "partition_spec_id",
                "content",
                "added_snapshot_id",
            ] {
                if !obj.contains_key(req) {
                    bail!("{fname} row {idx}: missing required Iceberg manifest_list field '{req}'");
                }
            }
            if obj["manifest_path"].as_str().unwrap_or("").is_empty() {
                bail!("{fname} row {idx}: empty manifest_path");
            }
        }
    } else if fname == "crystal_iceberg_manifest.avro" {
        for (idx, r) in rows.iter().enumerate() {
            let obj = r
                .as_object()
                .ok_or_else(|| anyhow!("{fname} row {idx}: expected object"))?;
            if !obj.contains_key("status") {
                bail!("{fname} row {idx}: missing 'status'");
            }
            let df = obj
                .get("data_file")
                .and_then(|v| v.as_object())
                .ok_or_else(|| anyhow!("{fname} row {idx}: missing nested record 'data_file'"))?;
            for req in [
                "file_path",
                "file_format",
                "record_count",
                "file_size_in_bytes",
            ] {
                if !df.contains_key(req) {
                    bail!("{fname} row {idx}: data_file missing '{req}'");
                }
            }
        }
    }

    let stem = path.file_stem().and_then(|s| s.to_str()).unwrap_or("");
    let expected_path = path.with_file_name(format!("{stem}.expected.json"));
    let mut sidecar_checked = false;
    if expected_path.exists() {
        let exp_text = fs::read_to_string(&expected_path)?;
        let exp_val: JsonValue = serde_json::from_str(&exp_text)?;
        if let Some(exp_rows) = exp_val.as_array() {
            if exp_rows.len() != rows.len() {
                bail!(
                    "{fname}: sidecar row count mismatch (expected {}, got {})",
                    exp_rows.len(),
                    rows.len()
                );
            }
            for (i, (act, exp)) in rows.iter().zip(exp_rows.iter()).enumerate() {
                if !json_semantic_eq(act, exp) {
                    bail!(
                        "{fname}: row {i} mismatch vs sidecar:\n  expected: {exp}\n  actual:   {act}"
                    );
                }
            }
            sidecar_checked = true;
        }
    }

    Ok(json!({
        "file": fname,
        "ok": true,
        "rows": rows.len(),
        "null_fields_seen": null_fields_seen,
        "nested_records_seen": nested_records_seen,
        "sidecar_checked": sidecar_checked,
        "schema_len": schema_json.len(),
        "first_row": rows.first()
    }))
}

fn run_validate_avro(crystal_dir: &Path, rust_out_dir: &Path) -> Result<()> {
    fs::create_dir_all(rust_out_dir)
        .with_context(|| format!("creating {}", rust_out_dir.display()))?;

    let schema = Schema::parse_str(RUST_AVRO_SCHEMA_JSON)
        .map_err(|e| anyhow!("Schema::parse_str failed: {e}"))?;

    let row_count = 200;
    let expected_rows = write_rust_avro_file(
        &rust_out_dir.join("rust_null.avro"),
        &schema,
        Codec::Null,
        row_count,
    )?;
    write_rust_avro_file(
        &rust_out_dir.join("rust_deflate.avro"),
        &schema,
        Codec::Deflate(DeflateSettings::default()),
        row_count,
    )?;
    write_rust_avro_file(
        &rust_out_dir.join("rust_snappy.avro"),
        &schema,
        Codec::Snappy,
        row_count,
    )?;
    fs::write(
        rust_out_dir.join("rust_expected.json"),
        serde_json::to_string_pretty(&expected_rows)?,
    )?;

    let expected_crystal_files = [
        "crystal_null.avro",
        "crystal_deflate.avro",
        "crystal_snappy.avro",
        "crystal_iceberg_manifest_list.avro",
        "crystal_iceberg_manifest.avro",
    ];

    let mut verified = Vec::new();
    let mut failures = Vec::new();

    if crystal_dir != Path::new("-") && crystal_dir.exists() {
        let mut avro_paths: Vec<_> = fs::read_dir(crystal_dir)?
            .filter_map(|e| e.ok().map(|e| e.path()))
            .filter(|p| p.extension().and_then(|s| s.to_str()) == Some("avro"))
            .collect();
        avro_paths.sort();

        for name in &expected_crystal_files {
            let p = crystal_dir.join(name);
            if !p.exists() && !avro_paths.is_empty() {
                failures.push(format!("missing expected Crystal Avro file: {name}"));
            }
        }

        for path in avro_paths {
            match verify_crystal_avro_file(&path) {
                Ok(info) => verified.push(info),
                Err(e) => failures.push(format!("{e:#}")),
            }
        }
    }

    let report = json!({
        "command": "validate-avro",
        "status": if failures.is_empty() { "ok" } else { "failed" },
        "crystal_verified": verified.len(),
        "crystal_files": verified,
        "rust_written": ["rust_null.avro", "rust_deflate.avro", "rust_snappy.avro"],
        "rust_rows": row_count,
        "failures": failures,
    });
    println!("{}", serde_json::to_string_pretty(&report)?);

    if !failures.is_empty() {
        bail!(
            "validate-avro failed with {} error(s): {}",
            failures.len(),
            failures.join("; ")
        );
    }
    Ok(())
}

fn main() -> Result<()> {
    let args: Vec<String> = env::args().collect();
    if args.len() < 3 {
        bail!("usage: avro_interop_rs <crystal_dir> <rust_out_dir>");
    }
    run_validate_avro(&PathBuf::from(&args[1]), &PathBuf::from(&args[2]))
}
