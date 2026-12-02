use std::io::Write;

use broca_provider::media_profile::{base64_encoded_len, ByteLimit, MediaProfile};
use flate2::{write::ZlibEncoder, Compression, Crc};

const PNG_SIGNATURE: &[u8] = b"\x89PNG\r\n\x1a\n";
const PIXEL_COLORS: u32 = 1 << 24;
const CHUNK_OVERHEAD: usize = 12;
const PADDING_CHUNK: usize = 1 << 20;

pub fn count(profile: &MediaProfile, images: Option<u32>) -> Result<Vec<Vec<u8>>, &'static str> {
    let images = images
        .or_else(|| {
            profile
                .image
                .max_count
                .and_then(|limit| limit.checked_add(1))
        })
        .ok_or("image count is not defined; pass --images")?;
    if !(1..=PIXEL_COLORS).contains(&images) {
        return Err("image count is outside the range of distinct RGB pixels");
    }
    (0..images).map(|id| png(id, None)).collect()
}

pub fn bytes(profile: &MediaProfile, target: Option<u64>) -> Result<Vec<Vec<u8>>, &'static str> {
    let target = target.unwrap_or(profile.request_cap_bytes);
    let first = png(0, None)?;
    let tiny = first.len() as u64;
    let tiny_groups = base64_encoded_len(tiny) / 4;
    let padded_groups = base64_encoded_len(tiny + CHUNK_OVERHEAD as u64) / 4;
    let needed = target / 4 + 1;
    // Base64 grows in four-byte groups. Respect the limit in its original unit,
    // staying strictly below it even when the last group is only partly filled.
    let decoded_ceiling = match profile.image.max_item_bytes {
        Some(ByteLimit::Decoded(limit)) => limit.saturating_sub(1),
        Some(ByteLimit::Encoded(limit)) => (limit.saturating_sub(1) / 4) * 3,
        None => u64::MAX,
    };
    if needed <= tiny_groups && tiny <= decoded_ceiling {
        return Ok(vec![first]);
    }
    let max_groups = (decoded_ceiling.div_ceil(3)).min(needed.max(padded_groups));
    if max_groups < padded_groups {
        return Err("per-image size limit is too small for a padded PNG");
    }
    let images = needed.div_ceil(max_groups);
    if images
        > u64::from(
            profile
                .image
                .max_count
                .unwrap_or(PIXEL_COLORS)
                .min(PIXEL_COLORS),
        )
    {
        return Err("byte target would also exceed the image count limit");
    }

    // Spread the exact encoded size over the fewest possible images. For a very
    // small override, leave room for the first padding chunk's length, type and CRC.
    let groups = needed.max(images * padded_groups);
    (0..images)
        .map(|id| {
            let groups = groups / images + u64::from(id < groups % images);
            let decoded = (groups * 3 - 2).max(tiny + CHUNK_OVERHEAD as u64);
            let decoded = usize::try_from(decoded).map_err(|_| "image size does not fit memory")?;
            png(id as u32, Some(decoded))
        })
        .collect()
}

fn png(id: u32, decoded_size: Option<usize>) -> Result<Vec<u8>, &'static str> {
    let rgb = id.to_be_bytes();
    let mut zlib = ZlibEncoder::new(Vec::new(), Compression::none());
    // One scanline: filter byte 0 (unfiltered), then the pixel's RGB channels.
    zlib.write_all(&rgb).map_err(|_| "PNG compression failed")?;
    let scanline = zlib.finish().map_err(|_| "PNG compression failed")?;

    let mut png = Vec::new();
    if let Some(size) = decoded_size {
        png.try_reserve_exact(size)
            .map_err(|_| "PNG allocation failed")?;
    }
    png.extend_from_slice(PNG_SIGNATURE);
    chunk(&mut png, b"IHDR", &[0, 0, 0, 1, 0, 0, 0, 1, 8, 2, 0, 0, 0]);
    chunk(&mut png, b"IDAT", &scanline);

    if let Some(size) = decoded_size {
        let mut remaining = size - png.len() - CHUNK_OVERHEAD;
        // A private ancillary chunk adds transport bytes without adding pixels or
        // image tokens. Limit individual chunks so PNG decoders can skip them cheaply.
        let padding = vec![0; PADDING_CHUNK.min(remaining - CHUNK_OVERHEAD)];
        while remaining != 0 {
            let mut size = remaining.min(PADDING_CHUNK + CHUNK_OVERHEAD);
            if (1..CHUNK_OVERHEAD).contains(&(remaining - size)) {
                size -= CHUNK_OVERHEAD;
            }
            chunk(&mut png, b"paDd", &padding[..size - CHUNK_OVERHEAD]);
            remaining -= size;
        }
    }
    chunk(&mut png, b"IEND", &[]);
    Ok(png)
}

fn chunk(png: &mut Vec<u8>, kind: &[u8; 4], bytes: &[u8]) {
    png.extend_from_slice(&(bytes.len() as u32).to_be_bytes());
    png.extend_from_slice(kind);
    png.extend_from_slice(bytes);
    let mut crc = Crc::new();
    crc.update(kind);
    crc.update(bytes);
    png.extend_from_slice(&crc.sum().to_be_bytes());
}
