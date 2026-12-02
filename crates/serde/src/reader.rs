/// Reads big-endian fields off the front of a byte slice.
pub struct Reader<'a>(pub &'a [u8]);

macro_rules! ints {
    ($($name:ident: $t:ty),*) => {$(
        pub fn $name(&mut self) -> Option<$t> {
            Some(<$t>::from_be_bytes(self.take(size_of::<$t>())?.try_into().ok()?))
        }
    )*};
}

impl<'a> Reader<'a> {
    ints!(i8: i8, i16: i16, u16: u16, i32: i32, i64: i64);

    pub fn take(&mut self, n: usize) -> Option<&'a [u8]> {
        let (x, rest) = self.0.split_at_checked(n)?;
        self.0 = rest;
        Some(x)
    }

    /// Unsigned LEB128, as Protobuf and Kafka's flexible versions write lengths.
    pub fn uvarint(&mut self) -> Option<u64> {
        let mut v = 0u64;
        for i in 0..10 {
            let x = self.take(1)?[0];
            v |= u64::from(x & 0x7f) << (7 * i);
            if x & 0x80 == 0 {
                return Some(v);
            }
        }
        None
    }

    /// Leftover bytes mean the record is something else.
    pub fn end<T>(self, v: T) -> Option<T> {
        self.0.is_empty().then_some(v)
    }
}
