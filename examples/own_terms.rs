//! How the terms of one segmented index file store their postings and
//! positions: how many keep them on their own, how long those are, and what
//! a list of the longest would take.
//!
//!     own_terms <index file> [term ...]
use std::collections::BTreeMap;

use siglake::index::puffin_blob;
use siglake::seg2::{Directory, Place, PositionsPlace, Terms, Trailer, TRAILER_LEN};

fn main() -> anyhow::Result<()> {
    let mut args = std::env::args().skip(1);
    let path = args.next().expect("an index file");
    let asked: Vec<String> = args.collect();
    let file = std::fs::read(&path)?;
    let (_, blob) = puffin_blob(&file)?;
    let trailer = Trailer::parse(&blob[blob.len() - TRAILER_LEN..])?;
    let range = trailer.directory();
    let directory = Directory::parse(&blob[range.start as usize..range.end as usize], &trailer)?;
    // (term bytes, postings stored, positions stored) of every term that
    // stores either on its own.
    let mut own: Vec<(usize, u64, u64)> = Vec::new();
    let (mut terms, mut blocks) = (0u64, 0u64);
    let mut found: BTreeMap<String, Vec<String>> = BTreeMap::new();
    for group in &directory.groups {
        for block in &group.blocks {
            blocks += 1;
            let at = block.dict.range();
            let raw = block.dict.open(&blob[at.start as usize..at.end as usize])?;
            let mut walk = Terms::new(raw, trailer.version, group, block)?;
            while let Some(entry) = walk.next()? {
                terms += 1;
                let postings = match &entry.place {
                    Place::Own { range, .. } => range.end - range.start,
                    Place::Shared(_) => 0,
                };
                let positions = match &entry.positions {
                    Some(PositionsPlace::Own { range, .. }) => range.end - range.start,
                    _ => 0,
                };
                if postings > 0 || positions > 0 {
                    own.push((walk.term().len(), postings, positions));
                }
                if let Ok(term) = std::str::from_utf8(walk.term()) {
                    if asked.iter().any(|a| a == term) {
                        found.entry(term.to_string()).or_default().push(format!("rows {} postings {postings} positions {positions}", entry.rows));
                    }
                }
            }
        }
    }
    println!(
        "{path}: {} bytes, directory {} bytes, {} groups, {blocks} blocks, {terms} terms, {} with postings or positions of their own",
        file.len(),
        trailer.dir_len,
        directory.groups.len(),
        own.len()
    );
    println!("at least | terms | their postings | their positions | a list of them (term, rows, two places)");
    for least in [1u64, 1 << 10, 2 << 10, 4 << 10, 8 << 10, 16 << 10, 32 << 10, 64 << 10, 256 << 10, 1 << 20] {
        let listed: Vec<&(usize, u64, u64)> = own.iter().filter(|(_, postings, positions)| *postings.max(positions) >= least).collect();
        let list: usize = listed.iter().map(|(term, ..)| term + 1 + 4 + 1 + 4 + 4 + 4 + 4 + 4 + 4).sum();
        println!(
            "{least:>8} | {:>7} | {:>12} | {:>12} | {:>9}",
            listed.len(),
            listed.iter().map(|(_, postings, _)| postings).sum::<u64>(),
            listed.iter().map(|(_, _, positions)| positions).sum::<u64>(),
            list
        );
    }
    for term in &asked {
        println!("{term}: {}", found.get(term).map_or("not there".to_string(), |places| places.join("; ")));
    }
    Ok(())
}
