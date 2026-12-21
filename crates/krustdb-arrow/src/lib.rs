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
