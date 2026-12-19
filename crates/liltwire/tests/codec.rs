#![cfg(feature = "codec")]
use liltwire::codec::{Codec, Compression, crc32, crc32c, crc64_nvme};
use std::borrow::Cow;

#[test]
fn auto_threshold_preserves_uncompressed_borrowing_and_exact_limits() -> std::io::Result<()> {
    let codec = Codec::new(256)?;
    let short = codec.encode(&[7; 255], Compression::Auto)?;
    let large = codec.encode(&[7; 256], Compression::Auto)?;
    assert!(matches!(codec.decode(&short)?, Cow::Borrowed(_)));
    assert_eq!(short.len(), 255 + liltwire::codec::OVERHEAD);
    assert!(large.len() < short.len());
    assert_eq!(codec.decode(&large)?.as_ref(), &[7; 256]);

    // A forced compressed body must also fit the cap, even if the input fits.
    let tiny = Codec::new(1)?;
    assert_eq!(
        tiny.encode(b"x", Compression::Lzma2).unwrap_err().kind(),
        std::io::ErrorKind::FileTooLarge
    );
    Ok(())
}

#[test]
fn standard_vectors_and_roundtrips() {
    assert_eq!(crc32(b"123456789"), 0xcbf43926);
    assert_eq!(crc32c(b"123456789"), 0xe3069283);
    assert_eq!(crc64_nvme(b"123456789"), 0xae8b14860a799888);
    let codec = Codec::new(1 << 20).unwrap();
    for mode in [Compression::None, Compression::Auto, Compression::Lzma2] {
        for input in [vec![], vec![0; 1], vec![0xff; 255], vec![3; 300_000]] {
            let data = codec.encode(&input, mode).unwrap();
            assert_eq!(&*codec.decode(&data).unwrap(), input);
            if mode == Compression::None {
                assert!(matches!(codec.decode(&data).unwrap(), Cow::Borrowed(_)));
            }
            if mode == Compression::Auto && input.len() > 255 {
                assert!(data.len() < input.len());
            }
        }
    }
}

#[test]
fn corrupt_truncated_oversized_and_trailing_payloads_fail() {
    let codec = Codec::new(8192).unwrap();
    let packed = codec.encode(&vec![7; 8192], Compression::Auto).unwrap();
    assert!(codec.encode(&vec![1; 8193], Compression::None).is_err());
    assert!(Codec::new(64).unwrap().decode(&packed).is_err());
    for i in 0..packed.len() {
        assert!(codec.decode(&packed[..i]).is_err());
        let mut changed = packed.clone();
        changed[i] ^= 1;
        assert!(codec.decode(&changed).is_err());
    }
    // Even correctly checksummed headers must match the decoded length.
    for n in [1u32, 8191, 8192] {
        let mut changed = packed[..packed.len() - 4].to_vec();
        changed[8..12].copy_from_slice(&n.to_le_bytes());
        if n == 8192 {
            changed.push(0);
        }
        changed.extend_from_slice(&crc32c(&changed).to_le_bytes());
        assert!(codec.decode(&changed).is_err());
    }
}

#[test]
fn compressed_growth_boundaries_and_inconsistent_header() -> std::io::Result<()> {
    let codec = Codec::new(64 * 1024 * 1024)?;
    for len in [65535, 65536, 65537, 131072, 131073, 1024 * 1024 + 1] {
        let data = vec![0x5a; len];
        let wire = codec.encode(&data, Compression::Auto)?;
        assert_eq!(codec.decode(&wire)?.as_ref(), data);
    }
    let mut truncated = codec.encode(b"tiny", Compression::Lzma2)?;
    truncated.truncate(truncated.len() - 4);
    truncated[8..12].copy_from_slice(&(64u32 * 1024 * 1024).to_le_bytes());
    truncated.extend_from_slice(&crc32c(&truncated).to_le_bytes());
    assert_eq!(
        codec.decode(&truncated).unwrap_err().kind(),
        std::io::ErrorKind::UnexpectedEof
    );
    Ok(())
}
