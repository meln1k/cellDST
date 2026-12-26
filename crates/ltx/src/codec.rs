//! Streaming LTX v0.5.2 encoder and backward-compatible decoder.

use crate::error::{Error, Result};
use crate::ltx::{
    checksum_page, lock_pgno, Crc64, Header, PageHeader, Trailer, CHECKSUM_SIZE, HEADER_SIZE,
    PAGE_HEADER_FLAG_SIZE, PAGE_HEADER_SIZE, TRAILER_SIZE,
};
use crate::CHECKSUM_FLAG;
use std::collections::BTreeMap;
use std::io::{Read, Write};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DecoderState {
    Header,
    Pages,
    Close,
    Closed,
}

/// How the encoder compresses each page, with the state that encoding reuses
/// from page to page.
enum PageEncoding {
    /// An independent LZ4 frame per page, as the pre-v0.5.2 Go encoder wrote.
    /// One frame encoder serves every page of the file: the next `write` after
    /// `try_finish` starts a new frame from a cleared state (lz4_flex resets
    /// its offsets, hasher and hash table), so each page's bytes equal a fresh
    /// encoder's while its 64 KiB buffers are kept. The test
    /// `a_reused_legacy_frame_encoder_writes_each_page_as_a_fresh_one_would`
    /// pins that.
    LegacyFrame(Box<lz4_flex::frame::FrameEncoder<Vec<u8>>>),
    /// A size-prefixed LZ4 block per page, byte-exact with LTX v0.5.2.
    SizedBlock(crate::lz4_block::Compressor),
}

/// The pre-v0.5.2 Go encoder uses independent 64 KiB blocks and writes a
/// content checksum. Litestream's legacy decoder expects the resulting
/// eight-byte frame trailer (end mark + checksum).
fn legacy_frame_info() -> lz4_flex::frame::FrameInfo {
    lz4_flex::frame::FrameInfo::new()
        .block_size(lz4_flex::frame::BlockSize::Max64KB)
        .block_mode(lz4_flex::frame::BlockMode::Independent)
        .content_checksum(true)
}

pub(crate) struct Decoder<R> {
    reader: R,
    state: DecoderState,
    pub(crate) header: Header,
    pub(crate) trailer: Trailer,
    hash: Crc64,
    rolling_checksum: u64,
}

impl<R: Read> Decoder<R> {
    pub(crate) fn new(reader: R) -> Self {
        Self {
            reader,
            state: DecoderState::Header,
            header: Header::default(),
            trailer: Trailer::default(),
            hash: Crc64::new(),
            rolling_checksum: 0,
        }
    }

    pub(crate) fn decode_header(&mut self) -> Result<()> {
        if self.state != DecoderState::Header {
            return Err(Error::LTXCorrupted);
        }
        let mut bytes = [0; HEADER_SIZE];
        self.reader.read_exact(&mut bytes)?;
        self.header = Header::parse(&bytes)?;
        self.header.validate()?;
        self.hash.update(&bytes);
        if !self.header.no_checksum() {
            self.rolling_checksum = CHECKSUM_FLAG;
        }
        self.state = DecoderState::Pages;
        Ok(())
    }

    pub(crate) fn decode_page(&mut self, data: &mut [u8]) -> Result<Option<PageHeader>> {
        if self.state == DecoderState::Close {
            return Ok(None);
        }
        if self.state != DecoderState::Pages || data.len() != self.header.page_size as usize {
            return Err(Error::LTXCorrupted);
        }

        let mut header_bytes = [0; PAGE_HEADER_SIZE];
        self.reader.read_exact(&mut header_bytes)?;
        let page = PageHeader::parse(&header_bytes)?;
        self.hash.update(&header_bytes);
        if page.is_zero() {
            self.state = DecoderState::Close;
            return Ok(None);
        }
        page.validate()?;

        if page.flags & PAGE_HEADER_FLAG_SIZE != 0 {
            let mut size_bytes = [0; 4];
            self.reader.read_exact(&mut size_bytes)?;
            self.hash.update(&size_bytes);
            let compressed_size = u32::from_be_bytes(size_bytes) as usize;
            if compressed_size > crate::lz4_block::compress_bound(data.len()) {
                return Err(Error::LTXCorrupted);
            }
            let mut compressed = vec![0; compressed_size];
            self.reader.read_exact(&mut compressed)?;
            let n = lz4_flex::block::decompress_into(&compressed, data)
                .map_err(|_| Error::LTXCorrupted)?;
            if n != data.len() {
                return Err(Error::LTXCorrupted);
            }
        } else {
            let mut decoder = lz4_flex::frame::FrameDecoder::new(&mut self.reader);
            decoder.read_exact(data).map_err(|_| Error::LTXCorrupted)?;
            let mut extra = [0; 1];
            if decoder.read(&mut extra).map_err(|_| Error::LTXCorrupted)? != 0 {
                return Err(Error::LTXCorrupted);
            }
        }

        self.hash.update(data);
        if self.header.is_snapshot()
            && !self.header.no_checksum()
            && page.pgno != lock_pgno(self.header.page_size)
        {
            self.rolling_checksum =
                CHECKSUM_FLAG | (self.rolling_checksum ^ checksum_page(page.pgno, data));
        }
        Ok(Some(page))
    }

    pub(crate) fn close(&mut self) -> Result<()> {
        if self.state == DecoderState::Closed {
            return Ok(());
        }
        if self.state != DecoderState::Close {
            return Err(Error::LTXCorrupted);
        }

        let mut remaining = Vec::new();
        self.reader.read_to_end(&mut remaining)?;
        if remaining.len() < 8 + TRAILER_SIZE {
            return Err(Error::LTXCorrupted);
        }

        let trailer_offset = remaining.len() - TRAILER_SIZE;
        let size_offset = trailer_offset - 8;
        let index_size = u64::from_be_bytes(
            remaining[size_offset..trailer_offset]
                .try_into()
                .map_err(|_| Error::LTXCorrupted)?,
        ) as usize;
        if index_size != size_offset {
            return Err(Error::LTXCorrupted);
        }
        verify_page_index(&remaining[..size_offset])?;

        self.trailer = Trailer::parse(&remaining[trailer_offset..])?;
        self.trailer.validate(self.header)?;
        self.hash
            .update(&remaining[..remaining.len() - CHECKSUM_SIZE]);
        if CHECKSUM_FLAG | self.hash.sum64() != self.trailer.file_checksum {
            return Err(Error::ChecksumMismatch);
        }
        if self.header.is_snapshot()
            && !self.header.no_checksum()
            && self.rolling_checksum != self.trailer.post_apply_checksum
        {
            return Err(Error::ChecksumMismatch);
        }

        self.state = DecoderState::Closed;
        Ok(())
    }
}

pub(crate) struct Encoder<W> {
    pub(crate) writer: W,
    pub(crate) header: Header,
    pub(crate) trailer: Trailer,
    hash: Crc64,
    index: BTreeMap<u32, (u64, u64)>,
    page_encoding: PageEncoding,
    bytes_written: u64,
    previous_page_number: u32,
    header_written: bool,
    closed: bool,
}

impl<W: Write> Encoder<W> {
    pub(crate) fn new_legacy(writer: W) -> Self {
        let frame = lz4_flex::frame::FrameEncoder::with_frame_info(legacy_frame_info(), Vec::new());
        Self::new(writer, PageEncoding::LegacyFrame(Box::new(frame)))
    }

    pub(crate) fn new_block(writer: W) -> Self {
        Self::new(writer, PageEncoding::SizedBlock(Default::default()))
    }

    fn new(writer: W, page_encoding: PageEncoding) -> Self {
        Self {
            writer,
            header: Header::default(),
            trailer: Trailer::default(),
            hash: Crc64::new(),
            index: BTreeMap::new(),
            page_encoding,
            bytes_written: 0,
            previous_page_number: 0,
            header_written: false,
            closed: false,
        }
    }

    pub(crate) fn encode_header(&mut self, header: Header) -> Result<()> {
        if self.header_written || self.closed {
            return Err(Error::LTXCorrupted);
        }
        header.validate()?;
        self.header = header;
        let bytes = header.marshal();
        self.write_hashed(&bytes)?;
        self.header_written = true;
        Ok(())
    }

    pub(crate) fn encode_page(&mut self, mut page: PageHeader, data: &[u8]) -> Result<()> {
        if !self.header_written
            || self.closed
            || page.pgno > self.header.commit
            || data.len() != self.header.page_size as usize
        {
            return Err(Error::LTXCorrupted);
        }
        page.validate()?;
        let lock_page = lock_pgno(self.header.page_size);
        if page.pgno == lock_page {
            return Err(Error::LTXCorrupted);
        }

        if self.header.is_snapshot() {
            if self.previous_page_number == 0 && page.pgno != 1 {
                return Err(Error::LTXCorrupted);
            }
            let expected = if self.previous_page_number == lock_page - 1 {
                self.previous_page_number + 2
            } else {
                self.previous_page_number + 1
            };
            if self.previous_page_number != 0 && page.pgno != expected {
                return Err(Error::LTXCorrupted);
            }
        } else if self.previous_page_number >= page.pgno {
            return Err(Error::LTXCorrupted);
        }

        let offset = self.bytes_written;
        let compressed = match &mut self.page_encoding {
            PageEncoding::LegacyFrame(frame) => {
                if page.flags != 0 {
                    return Err(Error::LTXCorrupted);
                }
                frame.write_all(data)?;
                frame.try_finish().map_err(|_| Error::LTXCorrupted)?;
                let compressed = std::mem::take(frame.get_mut());
                self.write_hashed(&page.marshal())?;
                compressed
            }
            PageEncoding::SizedBlock(compressor) => {
                let compressed = compressor.compress(data);
                page.flags |= PAGE_HEADER_FLAG_SIZE;
                self.write_hashed(&page.marshal())?;
                let size = u32::try_from(compressed.len())
                    .map_err(|_| Error::LTXCorrupted)?
                    .to_be_bytes();
                self.write_hashed(&size)?;
                compressed
            }
        };
        self.writer.write_all(&compressed)?;
        self.bytes_written += compressed.len() as u64;
        self.hash.update(data);

        self.previous_page_number = page.pgno;
        self.index
            .insert(page.pgno, (offset, self.bytes_written - offset));
        Ok(())
    }

    pub(crate) fn close(&mut self, post_apply_checksum: u64) -> Result<()> {
        if !self.header_written || self.closed {
            return Err(Error::LTXCorrupted);
        }

        self.write_hashed(&[0; PAGE_HEADER_SIZE])?;
        let index_offset = self.bytes_written;
        let mut index_bytes = Vec::new();
        for (&page_number, &(offset, size)) in &self.index {
            write_uvarint(&mut index_bytes, page_number as u64);
            write_uvarint(&mut index_bytes, offset);
            write_uvarint(&mut index_bytes, size);
        }
        write_uvarint(&mut index_bytes, 0);
        self.write_hashed(&index_bytes)?;
        self.write_hashed(&(self.bytes_written - index_offset).to_be_bytes())?;

        self.trailer.post_apply_checksum = post_apply_checksum;
        self.hash.update(&post_apply_checksum.to_be_bytes());
        self.trailer.file_checksum = CHECKSUM_FLAG | self.hash.sum64();
        self.trailer.validate(self.header)?;
        if self.header.commit == 0 && post_apply_checksum != CHECKSUM_FLAG {
            return Err(Error::LTXCorrupted);
        }
        self.writer.write_all(&self.trailer.marshal())?;
        self.bytes_written += TRAILER_SIZE as u64;
        self.closed = true;
        Ok(())
    }

    fn write_hashed(&mut self, bytes: &[u8]) -> Result<()> {
        self.writer.write_all(bytes)?;
        self.hash.update(bytes);
        self.bytes_written += bytes.len() as u64;
        Ok(())
    }
}

fn verify_page_index(bytes: &[u8]) -> Result<()> {
    decode_page_index(bytes).map(|_| ())
}

/// Decodes a page index into its `(pgno, frame_offset, frame_size)` entries.
/// The index is varint triples terminated by a `pgno == 0` marker; each entry
/// locates one page's whole frame (header plus LZ4 body) at `frame_offset` in
/// the file, `frame_size` bytes long. Paged restore builds its page map from
/// these, so it can range-read one frame without the object.
pub(crate) fn decode_page_index(bytes: &[u8]) -> Result<Vec<(u32, u64, u64)>> {
    let mut position = 0;
    let mut entries = Vec::new();
    loop {
        let page_number = read_uvarint(bytes, &mut position)?;
        if page_number == 0 {
            break;
        }
        let offset = read_uvarint(bytes, &mut position)?;
        let size = read_uvarint(bytes, &mut position)?;
        entries.push((page_number as u32, offset, size));
    }
    if position != bytes.len() {
        return Err(Error::LTXCorrupted);
    }
    Ok(entries)
}

/// Decodes one page frame — the `[header][optional 4-byte size][LZ4 body]` a
/// page-index entry locates — into `page_size` bytes, standalone from the
/// sequential [`Decoder`]. It reads the same two page encodings the decoder
/// does (a sized LZ4 block or a legacy LZ4 frame), so paged restore serves a
/// single ranged-read frame without materializing the object.
/// Decodes the frame that a page index says holds `pgno`. The frame names
/// its own page, so a wrong index entry or offset is an error, not another
/// page's bytes served as this one.
pub(crate) fn decode_page_frame_of(frame: &[u8], page_size: usize, pgno: u32) -> Result<Vec<u8>> {
    let header = frame.get(..PAGE_HEADER_SIZE).ok_or(Error::LTXCorrupted)?;
    if PageHeader::parse(header)?.pgno != pgno {
        return Err(Error::LTXCorrupted);
    }
    decode_page_frame(frame, page_size)
}

pub(crate) fn decode_page_frame(frame: &[u8], page_size: usize) -> Result<Vec<u8>> {
    let mut reader = std::io::Cursor::new(frame);
    let mut header_bytes = [0; PAGE_HEADER_SIZE];
    reader.read_exact(&mut header_bytes)?;
    let page = PageHeader::parse(&header_bytes)?;
    if page.is_zero() {
        return Err(Error::LTXCorrupted);
    }
    page.validate()?;

    let mut data = vec![0u8; page_size];
    if page.flags & PAGE_HEADER_FLAG_SIZE != 0 {
        let mut size_bytes = [0; 4];
        reader.read_exact(&mut size_bytes)?;
        let compressed_size = u32::from_be_bytes(size_bytes) as usize;
        if compressed_size > crate::lz4_block::compress_bound(page_size) {
            return Err(Error::LTXCorrupted);
        }
        let mut compressed = vec![0; compressed_size];
        reader.read_exact(&mut compressed)?;
        let n = lz4_flex::block::decompress_into(&compressed, &mut data)
            .map_err(|_| Error::LTXCorrupted)?;
        if n != page_size {
            return Err(Error::LTXCorrupted);
        }
    } else {
        let mut decoder = lz4_flex::frame::FrameDecoder::new(&mut reader);
        decoder
            .read_exact(&mut data)
            .map_err(|_| Error::LTXCorrupted)?;
    }
    Ok(data)
}

fn read_uvarint(bytes: &[u8], position: &mut usize) -> Result<u64> {
    let mut value = 0u64;
    let mut shift = 0u32;
    loop {
        let byte = *bytes.get(*position).ok_or(Error::LTXCorrupted)?;
        *position += 1;
        if byte < 0x80 {
            if shift >= 64 || (shift == 63 && byte > 1) {
                return Err(Error::LTXCorrupted);
            }
            return Ok(value | (u64::from(byte) << shift));
        }
        value |= u64::from(byte & 0x7f) << shift;
        shift += 7;
        if shift >= 70 {
            return Err(Error::LTXCorrupted);
        }
    }
}

fn write_uvarint(bytes: &mut Vec<u8>, mut value: u64) {
    while value >= 0x80 {
        bytes.push(value as u8 | 0x80);
        value >>= 7;
    }
    bytes.push(value as u8);
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ltx::{HEADER_FLAG_NO_CHECKSUM, VERSION};
    use crate::TXID;

    #[test]
    fn a_reused_legacy_frame_encoder_writes_each_page_as_a_fresh_one_would() {
        let page_size = 4096;
        let page = |seed: u8| -> Vec<u8> {
            (0..page_size)
                .map(|i| (i as u8).wrapping_mul(seed) ^ (i / 7) as u8)
                .collect()
        };
        // The third page repeats the first, so a hash table carried over from
        // an earlier page would find matches a fresh encoder cannot.
        let pages = [page(3), page(5), page(3)];
        let mut encoder = Encoder::new_legacy(Vec::new());
        (encoder.encode_header(Header {
            version: VERSION,
            flags: HEADER_FLAG_NO_CHECKSUM,
            page_size,
            commit: 3,
            min_txid: TXID(1),
            max_txid: TXID(1),
            ..Header::default()
        }))
        .unwrap();
        for (pgno, data) in (1..).zip(&pages) {
            let start = encoder.writer.len();
            let header = PageHeader { pgno, flags: 0 };
            encoder.encode_page(header, data).unwrap();
            let mut fresh =
                lz4_flex::frame::FrameEncoder::with_frame_info(legacy_frame_info(), Vec::new());
            fresh.write_all(data).unwrap();
            let mut expected = header.marshal().to_vec();
            expected.extend(fresh.finish().unwrap());
            assert_eq!(encoder.writer[start..], expected[..], "page {pgno}");
        }
    }
}
