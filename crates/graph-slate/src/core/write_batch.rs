use slatedb::bytes::Bytes;

use crate::GraphWriteOp;

#[derive(Clone, Debug)]
pub enum GraphWriteGuard {
    Absent(Bytes),
    Equals(Bytes, Bytes),
    /// The counter at the key is at most the bound; an absent counter is 0.
    AtMost(Bytes, u64),
}

impl GraphWriteGuard {
    pub fn absent<K>(key: K) -> Self
    where
        K: AsRef<[u8]>,
    {
        Self::Absent(Bytes::copy_from_slice(key.as_ref()))
    }

    pub fn equals<K, V>(key: K, value: V) -> Self
    where
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        Self::Equals(Bytes::copy_from_slice(key.as_ref()), Bytes::copy_from_slice(value.as_ref()))
    }

    pub fn at_most<K>(key: K, bound: u64) -> Self
    where
        K: AsRef<[u8]>,
    {
        Self::AtMost(Bytes::copy_from_slice(key.as_ref()), bound)
    }
}

#[derive(Clone, Debug, Default)]
pub struct GraphWriteBatch {
    pub ops: Vec<GraphWriteOp>,
}

impl GraphWriteBatch {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn put<K, V>(&mut self, key: K, value: V)
    where
        K: AsRef<[u8]>,
        V: AsRef<[u8]>,
    {
        self.ops.push(GraphWriteOp::Put(
            Bytes::copy_from_slice(key.as_ref()),
            Bytes::copy_from_slice(value.as_ref()),
        ));
    }

    pub fn delete<K>(&mut self, key: K)
    where
        K: AsRef<[u8]>,
    {
        self.ops.push(GraphWriteOp::Delete(Bytes::copy_from_slice(key.as_ref())));
    }

    pub fn is_empty(&self) -> bool {
        self.ops.is_empty()
    }

    pub fn len(&self) -> usize {
        self.ops.len()
    }
}
