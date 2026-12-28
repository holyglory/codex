//! Decode the page directory and the typed snapshot in one pass. Parsing
//! them independently scans every per-chat total twice. Serde flattening on
//! input would buffer all those totals as an intermediate representation.
use std::fmt;
use std::marker::PhantomData;

use serde::Deserialize;
use serde::Deserializer;
use serde::de::DeserializeOwned;
use serde::de::DeserializeSeed;
use serde::de::Error;
use serde::de::MapAccess;
use serde::de::Visitor;
use serde::de::value::MapAccessDeserializer;
use serde::de::value::StringDeserializer;

use super::Index;

pub(super) fn decode<T: DeserializeOwned>(
    bytes: &[u8],
    paged: impl Fn(&T) -> bool,
) -> crate::Result<(T, Option<Index>)> {
    // The writer puts the directory first. Preserve ordinary Serde decoding
    // for inline snapshots and reordered headers, including unknown fields.
    // A malformed paged directory must still fail the typed read.
    if bytes.starts_with(br#"{"metadataPages":"#) {
        let mut input = serde_json::Deserializer::from_slice(bytes);
        if let Ok((header, index)) = input.deserialize_map(Header::<T>(PhantomData)) {
            input.end()?;
            let index = paged(&header).then_some(index);
            return Ok((header, index));
        }
    }
    let header = serde_json::from_slice(bytes)?;
    let index = paged(&header)
        .then(|| serde_json::from_slice(bytes))
        .transpose()?;
    Ok((header, index))
}

struct Header<T>(PhantomData<T>);

impl<'de, T: Deserialize<'de>> Visitor<'de> for Header<T> {
    type Value = (T, Index);

    fn expecting(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str("a paged usage snapshot")
    }

    fn visit_map<A: MapAccess<'de>>(self, map: A) -> Result<Self::Value, A::Error> {
        let mut fields = Fields { map, index: None };
        let header = T::deserialize(MapAccessDeserializer::new(&mut fields))?;
        let index = fields
            .index
            .ok_or_else(|| A::Error::missing_field("metadataPages"))?;
        Ok((header, index))
    }
}

struct Fields<A> {
    map: A,
    index: Option<Index>,
}

impl<'de, A: MapAccess<'de>> MapAccess<'de> for Fields<A> {
    type Error = A::Error;

    fn next_key_seed<K: DeserializeSeed<'de>>(
        &mut self,
        seed: K,
    ) -> Result<Option<K::Value>, A::Error> {
        while let Some(key) = self.map.next_key::<String>()? {
            if key != "metadataPages" {
                return seed.deserialize(StringDeserializer::new(key)).map(Some);
            }
            if self.index.is_some() {
                return Err(A::Error::duplicate_field("metadataPages"));
            }
            self.index = Some(Index {
                metadata_pages: self.map.next_value()?,
            });
        }
        Ok(None)
    }

    fn next_value_seed<V: DeserializeSeed<'de>>(&mut self, seed: V) -> Result<V::Value, A::Error> {
        self.map.next_value_seed(seed)
    }
}
