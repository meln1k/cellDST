use celld_ltx::bundle::{decode_rows, encode, rows_tail_len, BundleEntry, TRAILER_LEN};

/// A reader that fetches only a bundle's tail, as bundle GC and the
/// compaction overlay do with ranged reads, gets the rows a whole read gets.
#[test]
fn a_bundles_rows_decode_from_its_tail_alone() {
    let entry = |cell: &str, cell_epoch, txid, len| BundleEntry {
        cell: cell.into(),
        cell_epoch,
        txid,
        bytes: vec![txid as u8; len],
    };
    let bundle = encode(&[
        entry("SpaceObject:a", 3, 7, 4096),
        entry("SpaceObject:bb", 1, 2, 100),
        entry("SpaceObject:a", 3, 8, 9000),
    ])
    .unwrap();
    let trailer = &bundle[bundle.len() - TRAILER_LEN as usize..];
    let tail_len = rows_tail_len(trailer).unwrap() as usize;
    assert!(tail_len < 200, "the tail holds the rows, not the L0 bytes");
    let tail = &bundle[bundle.len() - tail_len..];
    assert_eq!(decode_rows(tail).unwrap(), decode_rows(&bundle).unwrap());
    let rows = decode_rows(tail).unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| (row.txid, row.offset, row.len))
            .collect::<Vec<_>>(),
        [(7, 0, 4096), (2, 4096, 100), (8, 4196, 9000)]
    );
    // One byte short of the footer is refused, not read as fewer rows.
    assert!(decode_rows(&tail[1..]).is_err());
    assert!(rows_tail_len(&bundle[..8]).is_err());
}
