//! ShareGroupDescribe (KIP-932). krafka 0.32 has no admin call for it, so the request goes out
//! raw over krafka's own connection pool (its `internal` feature; the version is pinned).

use bytes::{Buf, BufMut, Bytes};
use krafka::Kafka;
use krafka::__private::protocol::ApiKey;
use krafka::__private::{kafka_metadata, kafka_pool};

use crate::model::{Assignment, GroupMember};
use crate::{Error, Result};

/// The only version Kafka 4.1+ accepts; 0 was 4.0's early access.
const VERSION: i16 = 1;
const GROUP_ID_NOT_FOUND: i16 = 69;

pub(crate) struct ShareGroup {
    pub assignor: String,
    pub members: Vec<GroupMember>,
}

/// `None` when the coordinator does not speak ShareGroupDescribe v1.
pub(crate) async fn describe(kafka: &Kafka, coordinator: i32, id: &str) -> Result<Option<ShareGroup>> {
    let metadata = kafka_metadata(kafka);
    let broker = match metadata.broker(coordinator) {
        Some(b) => b,
        None => {
            metadata.refresh().await?;
            metadata.broker(coordinator).ok_or_else(|| Error::NotFound(format!("broker {coordinator}")))?
        }
    };
    let conn = kafka_pool(kafka).get_connection_by_id(coordinator, broker.address()).await?;
    if conn.negotiate_api_version(ApiKey::ShareGroupDescribe, VERSION, VERSION).is_none() {
        return Ok(None);
    }
    let body = conn.send_request(ApiKey::ShareGroupDescribe, VERSION, |buf| request(id, buf)).await?;
    decode(body, id).map(Some)
}

fn request(id: &str, buf: &mut impl BufMut) -> krafka::Result<()> {
    buf.put_u8(2); // one group id
    put_uvarint(buf, id.len() as u32 + 1);
    buf.put_slice(id.as_bytes());
    buf.put_u8(0); // include_authorized_operations
    buf.put_u8(0); // no tagged fields
    Ok(())
}

fn put_uvarint(buf: &mut impl BufMut, mut v: u32) {
    while v >= 0x80 {
        buf.put_u8(v as u8 | 0x80);
        v >>= 7;
    }
    buf.put_u8(v as u8);
}

fn decode(body: Bytes, id: &str) -> Result<ShareGroup> {
    let mut r = Reader(body);
    r.i32()?; // throttle
    if r.len()? == 0 {
        return Err(Error::NotFound(format!("group {id}")));
    }
    let (code, message) = (r.i16()?, r.string()?);
    if code != 0 {
        return Err(match code {
            GROUP_ID_NOT_FOUND => Error::NotFound(format!("group {id}")),
            _ => Error::Invalid(message.unwrap_or_else(|| format!("ShareGroupDescribe failed with error code {code}"))),
        });
    }
    r.string()?; // group id
    r.string()?; // state
    r.i32()?; // group epoch
    r.i32()?; // assignment epoch
    let assignor = r.string()?.unwrap_or_default();
    let mut members = Vec::new();
    for _ in 0..r.len()? {
        let member_id = r.string()?.unwrap_or_default();
        r.string()?; // rack
        r.i32()?; // member epoch
        let (client_id, host) = (r.string()?.unwrap_or_default(), r.string()?.unwrap_or_default());
        for _ in 0..r.len()? {
            r.string()?; // subscribed topic
        }
        let mut assignments = Vec::new();
        for _ in 0..r.len()? {
            r.skip(16)?; // topic id
            let topic = r.string()?.unwrap_or_default();
            let mut partitions = Vec::new();
            for _ in 0..r.len()? {
                partitions.push(r.i32()?);
            }
            r.tags()?;
            partitions.sort_unstable();
            assignments.push(Assignment { topic, partitions });
        }
        r.tags()?; // assignment
        r.tags()?; // member
        assignments.sort_by(|a, b| a.topic.cmp(&b.topic));
        members.push(GroupMember { member_id, client_id, host, instance_id: None, assignments, tasks: None });
    }
    members.sort_by(|a, b| (&a.client_id, &a.member_id).cmp(&(&b.client_id, &b.member_id)));
    Ok(ShareGroup { assignor, members })
}

/// The flexible-version encodings the response uses.
struct Reader(Bytes);

impl Reader {
    fn skip(&mut self, n: usize) -> Result<()> {
        if self.0.remaining() < n {
            return Err(Error::Invalid("ShareGroupDescribe response is cut short".into()));
        }
        self.0.advance(n);
        Ok(())
    }

    fn i16(&mut self) -> Result<i16> {
        if self.0.remaining() < 2 { self.skip(2).map(|()| 0) } else { Ok(self.0.get_i16()) }
    }

    fn i32(&mut self) -> Result<i32> {
        if self.0.remaining() < 4 { self.skip(4).map(|()| 0) } else { Ok(self.0.get_i32()) }
    }

    fn uvarint(&mut self) -> Result<u32> {
        let mut v = 0u32;
        for shift in (0..35).step_by(7) {
            if !self.0.has_remaining() {
                return self.skip(1).map(|()| 0);
            }
            let b = self.0.get_u8();
            v |= u32::from(b & 0x7f) << shift;
            if b & 0x80 == 0 {
                return Ok(v);
            }
        }
        Err(Error::Invalid("ShareGroupDescribe response has a malformed length".into()))
    }

    /// Compact array length; a null array reads as empty.
    fn len(&mut self) -> Result<usize> {
        Ok(self.uvarint()?.saturating_sub(1) as usize)
    }

    /// Compact nullable string.
    fn string(&mut self) -> Result<Option<String>> {
        let Some(n) = self.uvarint()?.checked_sub(1) else { return Ok(None) };
        let n = n as usize;
        if self.0.remaining() < n {
            return self.skip(n).map(|()| None);
        }
        Ok(Some(String::from_utf8_lossy(&self.0.split_to(n)).into_owned()))
    }

    fn tags(&mut self) -> Result<()> {
        for _ in 0..self.uvarint()? {
            self.uvarint()?;
            let size = self.uvarint()? as usize;
            self.skip(size)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;

    use super::*;

    fn s(buf: &mut BytesMut, v: &str) {
        put_uvarint(buf, v.len() as u32 + 1);
        buf.put_slice(v.as_bytes());
    }

    #[test]
    fn request_is_one_compact_group_id() {
        let mut buf = BytesMut::new();
        request("g1", &mut buf).unwrap();
        assert_eq!(&buf[..], [2, 3, b'g', b'1', 0, 0]);
    }

    #[test]
    fn decodes_members_and_assignments() {
        let mut b = BytesMut::new();
        b.put_i32(0);
        b.put_u8(2); // one group
        b.put_i16(0);
        b.put_u8(0); // null message
        for v in ["g1", "Stable"] {
            s(&mut b, v);
        }
        b.put_i32(3);
        b.put_i32(3);
        s(&mut b, "simple");
        b.put_u8(2); // one member
        s(&mut b, "m1");
        b.put_u8(0); // null rack
        b.put_i32(3);
        s(&mut b, "client");
        s(&mut b, "/10.0.0.1");
        b.put_u8(2);
        s(&mut b, "orders");
        b.put_u8(2); // one assigned topic
        b.put_slice(&[7; 16]);
        s(&mut b, "orders");
        b.put_u8(3);
        b.put_i32(2);
        b.put_i32(0);
        b.put_slice(&[0, 0, 0]); // tags: topic, assignment, member
        b.put_i32(i32::MIN);
        b.put_u8(0);
        b.put_u8(0);

        let g = decode(b.clone().freeze(), "g1").unwrap();
        assert_eq!(g.assignor, "simple");
        let m = &g.members[0];
        assert_eq!((m.member_id.as_str(), m.client_id.as_str(), m.host.as_str()), ("m1", "client", "/10.0.0.1"));
        assert_eq!((m.assignments[0].topic.as_str(), &m.assignments[0].partitions), ("orders", &vec![0, 2]));

        assert!(decode(b.freeze().slice(..30), "g1").is_err());
    }

    #[test]
    fn unknown_group_is_not_found() {
        let mut b = BytesMut::new();
        b.put_i32(0);
        b.put_u8(2);
        b.put_i16(GROUP_ID_NOT_FOUND);
        s(&mut b, "nope");
        assert!(matches!(decode(b.freeze(), "g1"), Err(Error::NotFound(_))));
    }
}
