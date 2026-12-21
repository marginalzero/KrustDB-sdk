//! Strict flat-table interchange. A conversion never executes a query.
use arrow_array::{
    Array, ArrayRef, BinaryArray, BooleanArray, Date32Array, Float64Array, Int32Array, Int64Array,
    RecordBatch, StringArray, TimestampNanosecondArray, UInt8Array, UInt64Array,
};
use arrow_schema::{Field, Schema};
use krustdb_client::Value;
use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};
const NS: i64 = 946_684_800_000_000_000;
const DAYS: i32 = 10_957;

fn shift(x: i64, offset: i64, min: i64, max: i64) -> Result<Option<i64>, String> {
    if x == min {
        return Ok(None);
    }
    if x == min + 1 || x == max {
        return Err("infinity requires exact mode".into());
    }
    x.checked_add(offset)
        .filter(|v| *v <= max)
        .map(Some)
        .ok_or("epoch overflow".into())
}
fn array(v: &Value, exact: bool) -> Result<ArrayRef, String> {
    let b = v.bytes();
    let longs = || b.as_chunks::<8>().0.iter().copied().map(i64::from_le_bytes);
    let ints = || b.as_chunks::<4>().0.iter().copied().map(i32::from_le_bytes);
    Ok(match v.tag() {
        1 if b.iter().any(|x| *x > 1) => return Err("invalid boolean".into()),
        1 if exact => Arc::new(UInt8Array::from(b.to_vec())),
        1 => Arc::new(BooleanArray::from_iter(b.iter().map(|x| Some(*x == 1)))),
        6 | 14 if exact => Arc::new(Int32Array::from_iter_values(ints())),
        6 | 14 => {
            let off = if v.tag() == 14 { DAYS } else { 0 };
            let data = ints()
                .map(|x| {
                    shift(x.into(), off.into(), i32::MIN.into(), i32::MAX.into())
                        .map(|y| y.map(|z| z as i32))
                })
                .collect::<Result<Vec<_>, _>>()?;
            if v.tag() == 14 {
                Arc::new(Date32Array::from(data))
            } else {
                Arc::new(Int32Array::from(data))
            }
        }
        7 | 12 if exact => Arc::new(Int64Array::from_iter_values(longs())),
        7 | 12 => {
            let off = if v.tag() == 12 { NS } else { 0 };
            let data = longs()
                .map(|x| shift(x, off, i64::MIN, i64::MAX))
                .collect::<Result<Vec<_>, _>>()?;
            if v.tag() == 12 {
                Arc::new(TimestampNanosecondArray::from(data).with_timezone("UTC"))
            } else {
                Arc::new(Int64Array::from(data))
            }
        }
        9 if exact => Arc::new(UInt64Array::from_iter_values(longs().map(|x| x as u64))),
        9 => Arc::new(Float64Array::from_iter(longs().map(|x| {
            let f = f64::from_bits(x as u64);
            (!f.is_nan()).then_some(f)
        }))),
        11 if exact => Arc::new(BinaryArray::from_iter_values(v.symbols().unwrap())),
        11 => Arc::new(StringArray::from(
            v.symbols()
                .unwrap()
                .map(|s| {
                    std::str::from_utf8(s)
                        .map(|s| (!s.is_empty()).then_some(s))
                        .map_err(|_| "non-UTF8 symbol requires exact mode")
                })
                .collect::<Result<Vec<_>, _>>()?,
        )),
        t => return Err(format!("unsupported q tag {t}")),
    })
}

pub fn to_batch(table: &Value, exact: bool) -> Result<RecordBatch, String> {
    let mut names = HashSet::new();
    let mut arrays = Vec::new();
    let mut fields = Vec::new();
    for (name, v) in table.columns().ok_or("expected an unkeyed table")? {
        let n = std::str::from_utf8(name).map_err(|_| "non-UTF8 name")?;
        if !names.insert(n) {
            return Err("duplicate column".into());
        }
        let a = array(v, exact).map_err(|e| format!("{n}: {e}"))?;
        let f = Field::new(n, a.data_type().clone(), !exact && v.tag() != 1).with_metadata(
            HashMap::from([
                ("q.tag".into(), v.tag().to_string()),
                ("q.attribute".into(), v.attribute().to_string()),
            ]),
        );
        fields.push(f);
        arrays.push(a);
    }
    let schema = Schema::new_with_metadata(
        fields,
        HashMap::from([
            ("q.mapping".into(), "2".into()),
            ("q.keys".into(), "[]".into()),
            ("q.attribute".into(), table.attribute().to_string()),
            (
                "q.profile".into(),
                if exact { "exact" } else { "analytical" }.into(),
            ),
        ]),
    );
    RecordBatch::try_new(Arc::new(schema), arrays).map_err(|e| e.to_string())
}

fn unshift(x: Option<i64>, off: i64, min: i64, max: i64, exact: bool) -> Result<i64, String> {
    match x {
        Some(n) if exact => Ok(n),
        Some(n) => n
            .checked_sub(off)
            .filter(|v| *v > min + 1 && *v < max)
            .ok_or("reserved q value or epoch overflow".into()),
        None if exact => Err("null requires raw sentinel".into()),
        None => Ok(min),
    }
}
fn append_column(out: &mut Vec<u8>, a: &dyn Array, tag: i8, exact: bool) -> Result<(), String> {
    use arrow_schema::{DataType, TimeUnit};
    use krustdb_client::LIMIT;
    macro_rules! typed {
        ($t:ty) => {
            a.as_any()
                .downcast_ref::<$t>()
                .ok_or_else(|| format!("unexpected Arrow type {} for tag {tag}", a.data_type()))?
        };
    }
    out.extend([tag as u8, 0]);
    out.extend((a.len() as u32).to_le_bytes());
    if exact && a.null_count() > 0 {
        return Err("exact input cannot contain Arrow nulls".into());
    }
    let width = match tag {
        6 | 14 => 4,
        7 | 9 | 12 => 8,
        _ => 1,
    };
    if a.len() > (LIMIT - 8).saturating_sub(out.len()) / width {
        return Err("frame limit".into());
    }
    match tag {
        1 if a.null_count() != 0 => return Err("boolean has no null".into()),
        1 if exact => {
            for x in typed!(UInt8Array).values() {
                if *x > 1 {
                    return Err("invalid boolean".into());
                }
                out.push(*x)
            }
        }
        1 => out.extend(typed!(BooleanArray).values().iter().map(u8::from)),
        6 | 14 => {
            let off = if tag == 14 && !exact { DAYS } else { 0 };
            let mut append = |x: Option<i32>| -> Result<(), String> {
                let v = unshift(
                    x.map(i64::from),
                    off.into(),
                    i32::MIN.into(),
                    i32::MAX.into(),
                    exact,
                )?;
                out.extend((v as i32).to_le_bytes());
                Ok(())
            };
            if off != 0 {
                typed!(Date32Array).iter().try_for_each(&mut append)?
            } else {
                typed!(Int32Array).iter().try_for_each(&mut append)?
            }
        }
        7 | 12 => {
            let off = if tag == 12 && !exact { NS } else { 0 };
            let mut append = |x: Option<i64>| -> Result<(), String> {
                out.extend(unshift(x, off, i64::MIN, i64::MAX, exact)?.to_le_bytes());
                Ok(())
            };
            if off != 0 {
                if a.data_type() != &DataType::Timestamp(TimeUnit::Nanosecond, Some("UTC".into())) {
                    return Err("expected timestamp[ns, UTC]".into());
                }
                typed!(TimestampNanosecondArray)
                    .iter()
                    .try_for_each(&mut append)?
            } else {
                typed!(Int64Array).iter().try_for_each(&mut append)?
            }
        }
        9 if exact => {
            for x in typed!(UInt64Array).values() {
                out.extend(x.to_le_bytes())
            }
        }
        9 => {
            for x in typed!(Float64Array).iter() {
                if x.is_some_and(f64::is_nan) {
                    return Err("unmasked NaN requires exact mode".into());
                }
                out.extend(x.unwrap_or(f64::NAN).to_le_bytes())
            }
        }
        11 => {
            let mut symbol = |b: &[u8]| -> Result<(), String> {
                if b.contains(&0) {
                    return Err("NUL in symbol".into());
                }
                if b.len() >= (LIMIT - 8).saturating_sub(out.len()) {
                    return Err("frame limit".into());
                }
                out.extend(b);
                out.push(0);
                Ok(())
            };
            if exact {
                for b in typed!(BinaryArray).iter() {
                    symbol(b.unwrap())?
                }
            } else {
                for s in typed!(StringArray).iter() {
                    if s == Some("") {
                        return Err("empty string collides with null symbol".into());
                    }
                    symbol(s.unwrap_or_default().as_bytes())?
                }
            }
        }
        _ => return Err(format!("unsupported q tag {tag}")),
    }
    Ok(())
}

/// Build a plain value for insertion. Attribute and key claims are never installed.
pub fn from_batch(batch: &RecordBatch, target: &Value, exact: bool) -> Result<Value, String> {
    let schema = batch.schema();
    let m = schema.metadata();
    let version = m.get("q.mapping").map(String::as_str);
    let profile = m.get("q.profile").map(String::as_str);
    if exact && (version != Some("2") || profile != Some("exact"))
        || !exact
            && (version.is_some_and(|x| x != "1" && x != "2")
                || profile.is_some_and(|x| x != "analytical"))
        || m.get("q.keys").is_some_and(|k| k != "[]")
    {
        return Err("unsupported mapping, profile or keyed table".into());
    }
    let columns: Vec<_> = target.columns().ok_or("expected plain target")?.collect();
    if columns.len() != batch.num_columns() || columns.is_empty() {
        return Err("wrong column count".into());
    }
    let mut names = HashSet::new();
    for ((name, col), field) in columns.iter().zip(schema.fields()) {
        if *name != field.name().as_bytes() || !names.insert(*name) {
            return Err(format!("wrong column name or order at {}", field.name()));
        }
        let tag = field.metadata().get("q.tag");
        if (exact && tag.is_none()) || tag.is_some_and(|v| *v != col.tag().to_string()) {
            return Err(format!("{}: q tag mismatch", field.name()));
        }
    }
    let mut out = vec![98, 0, 99];
    out.extend(target.children()[0].children()[0].encode());
    out.extend([0, 0]);
    out.extend((columns.len() as u32).to_le_bytes());
    for (i, ((_, col), a)) in columns.iter().zip(batch.columns()).enumerate() {
        append_column(&mut out, a.as_ref(), col.tag(), exact)
            .map_err(|e| format!("{}: {e}", schema.field(i).name()))?;
    }
    Value::decode(&out).map_err(|e| format!("{e:?}"))
}
