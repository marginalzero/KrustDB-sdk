use crate::{Error, LIMIT};
use std::sync::Arc;

/// Immutable q data. Payloads are canonical little-endian, except GUIDs and
/// strings, whose wire byte order is significant. Symbols include their NUL.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Value {
    tag: i8,
    attr: u8,
    count: usize,
    data: Arc<[u8]>,
    children: Arc<[Value]>,
}
impl Value {
    pub fn long(n: i64) -> Self {
        Self {
            tag: -7,
            attr: 0,
            count: 1,
            data: Arc::from(n.to_le_bytes()),
            children: Arc::default(),
        }
    }
    pub fn tag(&self) -> i8 {
        self.tag
    }
    pub fn attribute(&self) -> u8 {
        self.attr
    }
    pub fn count(&self) -> usize {
        self.count
    }
    pub fn bytes(&self) -> &[u8] {
        &self.data
    }
    pub fn children(&self) -> &[Value] {
        &self.children
    }
    pub fn as_long(&self) -> Option<i64> {
        if self.tag == -7 {
            Some(i64::from_le_bytes(self.data[..].try_into().ok()?))
        } else {
            None
        }
    }
    pub fn symbols(&self) -> Option<impl Iterator<Item = &[u8]>> {
        (self.tag.abs() == 11).then(|| self.data.split(|b| *b == 0).take(self.count))
    }
    /// Names and column vectors in source order for a plain table.
    pub fn columns(&self) -> Option<impl Iterator<Item = (&[u8], &Value)>> {
        if self.tag != 98 {
            return None;
        }
        let pair = self.children[0].children();
        Some(pair[0].symbols()?.zip(pair[1].children()))
    }
    pub fn encode(&self) -> Vec<u8> {
        let mut out = Vec::new();
        self.append(&mut out);
        out
    }
    fn append(&self, out: &mut Vec<u8>) {
        out.push(self.tag as u8);
        if matches!(self.tag, 0..=19 | 98) {
            out.push(self.attr)
        }
        if matches!(self.tag, 0..=19 | 104 | 105) {
            out.extend((self.count as u32).to_le_bytes())
        }
        out.extend(self.bytes());
        for v in self.children() {
            v.append(out)
        }
    }
    pub fn decode(body: &[u8]) -> Result<Self, Error> {
        Self::read(body, true, 6)
    }
    pub(crate) fn read(body: &[u8], little: bool, level: u8) -> Result<Self, Error> {
        if body.len() > LIMIT - 8 {
            return Err(Error::Limit);
        }
        let mut input = Reader {
            rest: body,
            little,
            level,
            nodes_left: LIMIT / size_of::<Value>(),
        };
        if body.first() == Some(&128) {
            input.take(1)?;
            let err = input.string()?;
            if !input.rest.is_empty() {
                return Err(Error::Malformed);
            }
            return Err(Error::Q(err[..err.len() - 1].to_vec()));
        }
        let value = input.value(0)?;
        if !input.rest.is_empty() {
            return Err(Error::Malformed);
        }
        Ok(value)
    }
}

struct Reader<'a> {
    rest: &'a [u8],
    little: bool,
    level: u8,
    nodes_left: usize,
}
impl<'a> Reader<'a> {
    fn take(&mut self, n: usize) -> Result<&'a [u8], Error> {
        let (v, rest) = self.rest.split_at_checked(n).ok_or(Error::Malformed)?;
        self.rest = rest;
        Ok(v)
    }
    fn byte(&mut self) -> Result<u8, Error> {
        Ok(self.take(1)?[0])
    }
    fn string(&mut self) -> Result<&'a [u8], Error> {
        let n = self
            .rest
            .iter()
            .position(|&b| b == 0)
            .ok_or(Error::Malformed)?;
        self.take(n + 1)
    }
    fn value(&mut self, depth: usize) -> Result<Value, Error> {
        if depth > 64 || self.nodes_left == 0 {
            return Err(Error::Limit);
        }
        self.nodes_left -= 1;
        let tag = self.byte()? as i8;
        let family = tag.unsigned_abs();
        if (family == 2 && self.level < 3) || (matches!(family, 12 | 16) && self.level == 0) {
            return Err(Error::Unsupported(tag));
        }
        let attr = if matches!(tag, 0..=19 | 98) {
            self.byte()?
        } else {
            0
        };
        if attr > 4 {
            return Err(Error::Malformed);
        }
        let mut count = if matches!(tag, 0..=19 | 104 | 105) {
            let b = self.take(4)?.try_into().unwrap();
            let n = if self.little {
                u32::from_le_bytes(b)
            } else {
                u32::from_be_bytes(b)
            };
            if n as usize > LIMIT {
                return Err(Error::Limit);
            }
            n as usize
        } else {
            1
        };
        let mut data: Arc<[u8]> = Arc::default();
        let children = match tag {
            0 | 104 | 105 => count,
            99 | 127 => 2,
            98 | 106..=111 => 1,
            100 => {
                data = self.string()?.into();
                1
            }
            101..=103 => {
                data = self.take(1)?.into();
                0
            }
            _ => {
                if family == 11 {
                    let before = self.rest;
                    for _ in 0..count {
                        self.string()?;
                    }
                    data = before[..before.len() - self.rest.len()].into();
                } else {
                    let width = match family {
                        1 | 4 | 10 => 1,
                        2 => 16,
                        5 => 2,
                        6 | 8 | 13 | 14 | 17..=19 => 4,
                        7 | 9 | 12 | 15 | 16 => 8,
                        _ => return Err(Error::Unsupported(tag)),
                    };
                    data = self.take(width * count)?.into();
                    if !self.little && width > 1 && family != 2 {
                        for word in Arc::make_mut(&mut data).chunks_exact_mut(width) {
                            word.reverse()
                        }
                    }
                }
                0
            }
        };
        if children > self.nodes_left {
            return Err(Error::Limit);
        }
        if children > self.rest.len() / 2 {
            return Err(Error::Malformed);
        }
        let mut values = Vec::with_capacity(children);
        for _ in 0..children {
            values.push(self.value(depth + 1)?)
        }
        if matches!(tag, 99 | 127) {
            count = values[0].count;
            if values[1].count != count {
                return Err(Error::Malformed);
            }
        }
        if tag == 98 {
            let dict = &values[0];
            if dict.tag != 99 || dict.children[0].tag != 11 || dict.children[1].tag != 0 {
                return Err(Error::Malformed);
            }
            let cols = dict.children[1].children();
            count = cols.first().map_or(0, Value::count);
            if cols
                .iter()
                .any(|c| c.count != count || !matches!(c.tag, 0..=19 | 98))
            {
                return Err(Error::Malformed);
            }
        }
        Ok(Value {
            tag,
            attr,
            count,
            data,
            children: values.into(),
        })
    }
}

impl Value {
    pub fn symbol(name: &[u8]) -> Result<Self, Error> {
        if name.contains(&0) {
            return Err(Error::Malformed);
        }
        if name.len() > LIMIT - 10 {
            return Err(Error::Limit);
        }
        let mut b = vec![(-11i8) as u8];
        b.extend(name);
        b.push(0);
        Self::decode(&b)
    }

    /// Build a typed application without rendering data as q source.
    pub fn call(function: &[u8], args: &[Value]) -> Result<Self, Error> {
        if function.is_empty() || args.is_empty() {
            return Err(Error::Configuration);
        }
        let name = Self::symbol(function)?;
        let mut b = vec![0, 0];
        let count = u32::try_from(args.len() + 1).map_err(|_| Error::Limit)?;
        b.extend(count.to_le_bytes());
        for arg in std::iter::once(&name).chain(args) {
            arg.append(&mut b);
            if b.len() > LIMIT - 8 {
                return Err(Error::Limit);
            }
        }
        Self::decode(&b)
    }
}
