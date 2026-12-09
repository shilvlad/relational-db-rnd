//! Append-only slotted page. Slots grow from the front, records from the back.
//! All integer fields are little-endian. No on-disk compatibility promised.
pub const PAGE_SIZE: usize = 8192;
const MAGIC: [u8; 4] = *b"RDP1";
const HEADER: usize = 8;
const SLOT_SIZE: usize = 4;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PageError {
    EmptyRecord,
    Full,
    InvalidSlot,
    Corrupt,
}

pub struct Page {
    bytes: Box<[u8; PAGE_SIZE]>,
}

impl Default for Page {
    fn default() -> Self { Self::new() }
}

impl Page {
    pub fn new() -> Self {
        let mut page = Self { bytes: Box::new([0; PAGE_SIZE]) };
        page.bytes[..4].copy_from_slice(&MAGIC);
        page.write_u16(6, PAGE_SIZE as u16);
        page
    }

    /// Validate structure before accepting bytes from an untrusted source.
    /// A checksum is not implemented; structural validation is not integrity protection.
    pub fn from_bytes(bytes: [u8; PAGE_SIZE]) -> Result<Self, PageError> {
        let page = Self { bytes: Box::new(bytes) };
        if page.bytes[..4] != MAGIC { return Err(PageError::Corrupt); }
        let end = page.free_end();
        if end > PAGE_SIZE || page.directory_end() > end {
            return Err(PageError::Corrupt);
        }
        // Insert-only pages store records contiguously in reverse slot order.
        let mut upper = PAGE_SIZE;
        for slot in 0..page.len() {
            let (offset, size) = page.slot(slot);
            if size == 0 || offset < end || offset + size != upper {
                return Err(PageError::Corrupt);
            }
            upper = offset;
        }
        if upper != end { return Err(PageError::Corrupt); }
        Ok(page)
    }

    pub fn as_bytes(&self) -> &[u8; PAGE_SIZE] { &self.bytes }
    pub fn len(&self) -> u16 { self.read_u16(4) }
    pub fn is_empty(&self) -> bool { self.len() == 0 }
    pub fn free_space(&self) -> usize { self.free_end() - self.directory_end() }

    /// Return a stable slot ID within this page. Failure leaves the page unchanged.
    pub fn insert(&mut self, record: &[u8]) -> Result<u16, PageError> {
        if record.is_empty() { return Err(PageError::EmptyRecord); }
        let free = self.free_space();
        if free < SLOT_SIZE || record.len() > free - SLOT_SIZE {
            return Err(PageError::Full);
        }
        let id = self.len();
        let end = self.free_end();
        let offset = end - record.len();
        let slot_offset = self.directory_end();
        self.bytes[offset..end].copy_from_slice(record);
        self.write_u16(slot_offset, offset as u16);
        self.write_u16(slot_offset + 2, record.len() as u16);
        self.write_u16(4, id + 1);
        self.write_u16(6, offset as u16);
        Ok(id)
    }

    /// Borrow an existing record without allocating or copying its payload.
    pub fn get(&self, id: u16) -> Result<&[u8], PageError> {
        if id >= self.len() { return Err(PageError::InvalidSlot); }
        let (offset, size) = self.slot(id);
        Ok(&self.bytes[offset..offset + size])
    }

    fn read_u16(&self, offset: usize) -> u16 {
        u16::from_le_bytes([self.bytes[offset], self.bytes[offset + 1]])
    }
    fn write_u16(&mut self, offset: usize, value: u16) {
        self.bytes[offset..offset + 2].copy_from_slice(&value.to_le_bytes());
    }
    fn free_end(&self) -> usize { self.read_u16(6) as usize }
    fn directory_end(&self) -> usize { HEADER + self.len() as usize * SLOT_SIZE }
    fn slot(&self, id: u16) -> (usize, usize) {
        let pos = HEADER + id as usize * SLOT_SIZE;
        (self.read_u16(pos) as usize, self.read_u16(pos + 2) as usize)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn insert_read_and_reopen() {
        let mut page = Page::new();
        assert_eq!(page.insert(b"hello"), Ok(0));
        assert_eq!(page.insert(b"world"), Ok(1));
        assert_eq!(page.get(0), Ok(&b"hello"[..]));
        let reopened = Page::from_bytes(*page.as_bytes()).unwrap();
        assert_eq!(reopened.get(1), Ok(&b"world"[..]));
        assert_eq!(reopened.get(2), Err(PageError::InvalidSlot));
    }

    #[test]
    fn exact_fit_and_failure_atomicity() {
        let mut page = Page::new();
        let payload = vec![0xA5; PAGE_SIZE - HEADER - SLOT_SIZE];
        assert_eq!(page.insert(&payload), Ok(0));
        assert_eq!(page.free_space(), 0);
        let before = *page.as_bytes();
        assert_eq!(page.insert(b"x"), Err(PageError::Full));
        assert_eq!(page.insert(b""), Err(PageError::EmptyRecord));
        assert_eq!(page.as_bytes(), &before);
        assert_eq!(page.get(0).unwrap(), payload.as_slice());
    }

    #[test]
    fn rejects_corruption() {
        let mut page = Page::new();
        page.insert(b"abc").unwrap();
        let mut bytes = *page.as_bytes();
        bytes[4..6].copy_from_slice(&u16::MAX.to_le_bytes());
        assert!(matches!(Page::from_bytes(bytes), Err(PageError::Corrupt)));
        let mut bytes = *page.as_bytes();
        bytes[HEADER..HEADER+2].copy_from_slice(&0u16.to_le_bytes());
        assert!(matches!(Page::from_bytes(bytes), Err(PageError::Corrupt)));
        let mut bytes = *page.as_bytes();
        bytes[0] = 0;
        assert!(matches!(Page::from_bytes(bytes), Err(PageError::Corrupt)));
    }

    #[test]
    fn many_records_roundtrip() {
        let mut page = Page::new();
        for i in 0..1000u32 {
            assert_eq!(page.insert(&i.to_le_bytes()), Ok(i as u16));
        }
        let reopened = Page::from_bytes(*page.as_bytes()).unwrap();
        for i in 0..1000u32 {
            assert_eq!(reopened.get(i as u16).unwrap(), &i.to_le_bytes());
        }
    }
}
