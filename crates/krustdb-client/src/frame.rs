use crate::{Error, LIMIT, Value};
use std::io::Read;

pub(crate) fn receive(r: &mut impl Read, cap: u8) -> Result<(u8, Result<Value, Error>), Error> {
    let mut h = [0; 8];
    r.read_exact(&mut h)?;
    if h[0] > 1 || h[1] > 2 || h[2] > 2 {
        return Err(Error::Malformed);
    }
    let little = h[0] == 1;
    let bytes = h[4..].try_into().unwrap();
    let n = if little {
        u32::from_le_bytes(bytes)
    } else {
        u32::from_be_bytes(bytes)
    } as usize;
    if h[3] != 0 || n > LIMIT {
        return Err(Error::Limit);
    }
    if n < 9 {
        return Err(Error::Malformed);
    }
    let mut data = vec![0; n - 8];
    r.read_exact(&mut data)?;
    if h[2] != 0 {
        if cap == 0 {
            return Err(Error::Negotiation);
        }
        data = expand(&data, little, h[2] == 2)?;
    }
    Ok((h[1], Value::read(&data, little, cap)))
}

fn expand(input: &[u8], little: bool, wide: bool) -> Result<Vec<u8>, Error> {
    let (size, compressed) = input
        .split_at_checked(if wide { 8 } else { 4 })
        .ok_or(Error::Malformed)?;
    let length = size.iter().enumerate().fold(0u64, |n, (i, b)| {
        n | ((*b as u64) << (8 * if little { i } else { size.len() - 1 - i }))
    });
    if length > LIMIT as u64 {
        return Err(Error::Limit);
    }
    if length < 9 {
        return Err(Error::Malformed);
    }
    let len = length as usize - 8;
    let mut out = Vec::with_capacity(len);
    let mut offsets = [None; 256];
    let mut cursor = 0;
    let mut tokens = compressed.iter().copied();
    while out.len() < len {
        let mask = tokens.next().ok_or(Error::Malformed)?;
        for bit in 0..8 {
            if out.len() == len {
                break;
            }
            let code = tokens.next().ok_or(Error::Malformed)?;
            let matched = mask & (1 << bit) != 0;
            let start = out.len();
            if matched {
                let pos: usize = offsets[code as usize].ok_or(Error::Malformed)?;
                let n = tokens.next().ok_or(Error::Malformed)? as usize + 2;
                if start + n > len {
                    return Err(Error::Malformed);
                }
                for i in pos..pos + n {
                    out.push(out[i])
                }
            } else {
                out.push(code)
            }
            // Only the first pair of a match participates in the rolling dictionary.
            let end = if matched { start + 2 } else { out.len() };
            while cursor + 1 < end {
                offsets[(out[cursor] ^ out[cursor + 1]) as usize] = Some(cursor);
                cursor += 1;
            }
            if matched {
                cursor = out.len()
            }
        }
    }
    if tokens.len() != 0 {
        return Err(Error::Malformed);
    }
    Ok(out)
}
