//! Aligned members let a local snapshot share immutable extents with the
//! working copy. The on-wire data and its SHA-256 never depend on filesystem
//! support. A dictionary cut may end halfway through a live block, so copy
//! all partial blocks explicitly.
use super::ImageWriter;
use anyhow::{Result, ensure};
#[cfg(test)]
use std::io::BufReader;
use std::{
    fs::File,
    io::{BufWriter, Read, Seek, SeekFrom, Write},
};

const BLOCK: usize = 4096;

fn padding(at: u64) -> usize {
    (at.wrapping_neg() % BLOCK as u64) as usize
}

#[cfg(target_os = "linux")]
fn clone_prefix(src: &File, from: u64, dst: &File, to: u64, len: u64) -> u64 {
    use std::os::fd::AsRawFd;
    let size = len / BLOCK as u64 * BLOCK as u64;
    if size == 0 {
        return 0;
    }
    let range = libc::file_clone_range {
        src_fd: src.as_raw_fd().into(),
        src_offset: from,
        src_length: size,
        dest_offset: to,
    };
    // SAFETY: range has the Linux UAPI layout. Both file descriptors and
    // the read-only argument remain live until the ioctl returns.
    if unsafe { libc::ioctl(dst.as_raw_fd(), libc::FICLONERANGE, &range) } == 0 {
        size
    } else {
        0
    }
}
#[cfg(not(target_os = "linux"))]
fn clone_prefix(_: &File, _: u64, _: &File, _: u64, _: u64) -> u64 {
    0
}

#[cfg(test)]
pub(super) fn align(out: &mut BufWriter<ImageWriter<'_>>) -> Result<u64> {
    out.flush()?;
    let pos = out.get_mut().file.stream_position()?;
    let pad = padding(pos);
    out.write_all(&[0; BLOCK][..pad])?;
    out.flush()?;
    Ok(pos + pad as u64)
}

pub(super) fn write(
    out: &mut BufWriter<ImageWriter<'_>>,
    mut src: File,
    len: u64,
    aligned: bool,
    scratch: &mut [u8],
) -> Result<()> {
    let mut cloned = 0;
    if aligned {
        ensure!(!scratch.is_empty(), "missing snapshot buffer");
        #[cfg(test)]
        let offset = align(out)?;
        #[cfg(not(test))]
        let offset = {
            out.flush()?;
            let pos = out.get_mut().file.stream_position()?;
            let pad = padding(pos);
            out.write_all(&[0; BLOCK][..pad])?;
            out.flush()?;
            pos + pad as u64
        };
        let writer = out.get_mut();
        cloned = clone_prefix(&src, 0, writer.file.as_file(), offset, len);
        if cloned > 0 {
            writer.file.seek(SeekFrom::Start(offset + cloned))?;
            // The transfer protocol still authenticates the complete byte
            // stream, including extents for which no write was necessary.
            let mut left = cloned;
            while left != 0 {
                let n = scratch.len().min(left as usize);
                src.read_exact(&mut scratch[..n])?;
                writer.sha.update(&scratch[..n]);
                writer.pacer.account_read(n)?;
                left -= n as u64;
            }
        }
    }
    let n = std::io::copy(&mut src.take(len - cloned), out)?;
    ensure!(n + cloned == len, "checkpoint changed during publication");
    Ok(())
}

#[cfg(test)]
pub(super) fn extract(
    input: &mut BufReader<File>,
    mut dst: File,
    len: u64,
    aligned: bool,
) -> Result<()> {
    let mut cloned = 0;
    if aligned {
        let pos = input.stream_position()?;
        let pad = padding(pos);
        let mut buffer = [0; BLOCK];
        input.read_exact(&mut buffer[..pad])?;
        ensure!(
            buffer[..pad].iter().all(|b| *b == 0),
            "invalid snapshot padding"
        );
        let offset = pos + pad as u64;
        let size = input.get_ref().metadata()?.len();
        ensure!(
            offset.checked_add(len).is_some_and(|end| end <= size),
            "short snapshot member"
        );
        cloned = clone_prefix(input.get_ref(), offset, &dst, 0, len);
        if cloned > 0 {
            input.seek(SeekFrom::Start(offset + cloned))?;
            dst.seek(SeekFrom::Start(cloned))?;
        }
    }
    let n = std::io::copy(&mut input.take(len - cloned), &mut dst)?;
    ensure!(n + cloned == len, "short snapshot member");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cluster::snapshot::hash;
    use ring::digest::{Context, SHA256};
    use tempfile::NamedTempFile;

    #[test]
    fn aligned_members_exclude_growing_suffix_and_hash_the_exact_transfer_stream() {
        let mut image = NamedTempFile::new().unwrap();
        let mut dictionary = NamedTempFile::new().unwrap();
        let bytes = (0..BLOCK * 8 + 13)
            .map(|i| (i % 251) as u8)
            .collect::<Vec<_>>();
        dictionary.write_all(&bytes).unwrap();
        let sizes = [0, 1, BLOCK - 1, BLOCK, BLOCK + 7, BLOCK * 5 + 23];
        let mut digest = Context::new(&SHA256);
        {
            let mut out = BufWriter::new(ImageWriter {
                file: &mut image,
                sha: &mut digest,
                pacer: crate::storage::Pacer::new(0),
            });
            out.write_all(b"header").unwrap();
            for n in sizes {
                write(
                    &mut out,
                    dictionary.reopen().unwrap(),
                    n as u64,
                    true,
                    &mut [0; 777],
                )
                .unwrap();
            }
            out.flush().unwrap();
        }
        dictionary.write_all(b"new records").unwrap();
        let mut raw = std::fs::read(image.path()).unwrap();
        assert_eq!(digest.finish().as_ref(), hash(image.path()).unwrap());
        let mut input = BufReader::new(image.reopen().unwrap());
        input.seek(SeekFrom::Start(6)).unwrap();
        for n in sizes {
            let file = NamedTempFile::new().unwrap();
            extract(&mut input, file.reopen().unwrap(), n as u64, true).unwrap();
            assert_eq!(&std::fs::read(file.path()).unwrap(), &bytes[..n]);
        }
        assert_eq!(input.stream_position().unwrap(), raw.len() as u64);
        raw[6] = 1;
        std::fs::write(image.path(), raw).unwrap();
        let mut input = BufReader::new(image.reopen().unwrap());
        input.seek(SeekFrom::Start(6)).unwrap();
        assert!(extract(&mut input, tempfile::tempfile().unwrap(), 0, true).is_err());
    }
}
