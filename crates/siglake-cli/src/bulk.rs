use std::fs::File;
use std::io::{BufRead, Read};
use std::path::{Path, PathBuf};

use anyhow::{ensure, Context, Result};
use serde_json::json;
use siglake_storage::iceberg::bulk::{BulkUnit, MAX_COMMIT_BYTES, MAX_UNIT_BYTES};
use uuid::Uuid;

#[derive(clap::Args, Debug)]
pub struct Args {
    /// Managed index ID in the selected namespace.
    #[arg(long)]
    index: String,
    /// Print the target identity and mapped Arrow schema.
    #[arg(long,conflicts_with_all=["source","table_uuid","inputs","unit_stdin","parquet_source"])]
    describe: bool,
    /// Stable source name. The filename identifies a unit within this source.
    #[arg(long, required_unless_present = "describe")]
    source: Option<String>,
    /// Bind every acknowledgement to this table incarnation.
    #[arg(long, required_unless_present = "describe")]
    table_uuid: Option<Uuid>,
    /// Maximum combined IPC bytes per durable commit, in MiB.
    #[arg(long,default_value_t=512,value_parser=clap::value_parser!(u64).range(1..=1024))]
    commit_mib: u64,
    /// Stream bounded IPC units into a Parquet file of this compressed size.
    /// Publish at a unit boundary once the encoder reaches the target.
    #[arg(long, conflicts_with = "commit_mib", value_parser=clap::value_parser!(u64).range(1..=1024))]
    target_file_mib: Option<u64>,
    /// Target this many streamed data files per snapshot, rounding to whole source units.
    #[arg(long, requires="target_file_mib", value_parser=clap::value_parser!(u64).range(1..=8))]
    files_per_commit: Option<u64>,
    #[arg(long, default_value = "warehouse")]
    warehouse: String,
    #[arg(long, env = "SIGLAKE_WAREHOUSE_URL")]
    warehouse_url: Option<String>,
    #[arg(long, env = "SIGLAKE_CATALOG_URI")]
    catalog_uri: Option<String>,
    #[arg(long)]
    namespace: Option<String>,
    /// Read bounded named IPC files from stdin. Each JSON line {"name":"...","bytes":N}
    /// precedes exactly N IPC bytes. Finish with a JSON line {"end":unit_count} and EOF.
    #[arg(long, requires = "target_file_mib", conflicts_with = "inputs")]
    unit_stdin: bool,
    /// Import rows directly from bounded original Parquet row groups into the mapped table.
    #[arg(long,requires="target_file_mib",conflicts_with_all=["unit_stdin","inputs"])]
    parquet_source: Option<PathBuf>,
    /// Exclude a named input-only column before applying the declared mapping. Repeatable.
    #[arg(long, requires = "parquet_source")]
    exclude_source_field: Vec<String>,
    /// First physical input group, starting at zero.
    #[arg(long, requires = "parquet_source")]
    first_row_group: Option<usize>,
    /// Number of consecutive original groups to append.
    #[arg(long, requires = "parquet_source")]
    row_groups: Option<usize>,
    /// Uncompressed Arrow IPC files named by the source's stable unit IDs.
    #[arg(value_name="FILE",required_unless_present_any=["describe","unit_stdin","parquet_source"],num_args=1..)]
    inputs: Vec<PathBuf>,
}

struct FramedUnits<R> {
    reader: R,
    units: u64,
    finished: bool,
}

impl<R: BufRead> FramedUnits<R> {
    fn new(reader: R) -> Self {
        Self {
            reader,
            units: 0,
            finished: false,
        }
    }

    fn frame(&mut self) -> Result<Option<BulkUnit>> {
        const HEADER_LIMIT: usize = 4096;
        let mut header = Vec::new();
        self.reader
            .by_ref()
            .take((HEADER_LIMIT + 1) as u64)
            .read_until(b'\n', &mut header)?;
        ensure!(
            !header.is_empty() && header.len() <= HEADER_LIMIT && header.last() == Some(&b'\n'),
            "truncated or oversized IPC stream header"
        );
        let value: serde_json::Value = serde_json::from_slice(&header)?;
        let fields = value
            .as_object()
            .context("expected an IPC stream header object")?;
        if let Some(end) = fields.get("end") {
            ensure!(
                fields.len() == 1 && end.as_u64() == Some(self.units),
                "incorrect final IPC unit count"
            );
            ensure!(
                self.reader.fill_buf()?.is_empty(),
                "unexpected data after final IPC stream header"
            );
            return Ok(None);
        }
        ensure!(fields.len() == 2, "expected IPC unit name and byte length");
        let name = fields
            .get("name")
            .and_then(|name| name.as_str())
            .context("missing IPC unit name")?;
        ensure!(
            !name.is_empty() && name.len() <= 1024,
            "invalid IPC unit name"
        );
        let size = fields
            .get("bytes")
            .and_then(|bytes| bytes.as_u64())
            .context("invalid IPC unit byte length")?;
        ensure!(
            size > 0 && size <= MAX_UNIT_BYTES as u64,
            "IPC stream unit exceeds limit or is empty"
        );
        let mut ipc = vec![0; size as usize];
        self.reader
            .read_exact(&mut ipc)
            .with_context(|| format!("truncated IPC unit {name}"))?;
        self.units += 1;
        Ok(Some(BulkUnit {
            name: name.to_owned(),
            ipc,
        }))
    }
}

impl<R: BufRead> Iterator for FramedUnits<R> {
    type Item = Result<BulkUnit>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        match self.frame() {
            Ok(Some(unit)) => Some(Ok(unit)),
            Ok(None) => {
                self.finished = true;
                None
            }
            Err(err) => {
                self.finished = true;
                Some(Err(err))
            }
        }
    }
}

pub async fn run(data_dir: &Path, args: Args) -> Result<()> {
    let ice = super::open_iceberg(
        data_dir,
        &args.warehouse,
        args.warehouse_url.as_deref(),
        args.catalog_uri.as_deref(),
        args.namespace.as_deref(),
    )
    .await?;
    if args.describe {
        let (uuid, config) = ice.describe_bulk_target(&args.index).await?;
        let fields:Vec<_>=config.to_arrow_schema().fields().iter().map(|field|json!({
            "name":field.name(),"type":field.data_type().to_string(),"nullable":field.is_nullable()
        })).collect();
        println!(
            "{}",
            json!({"table_uuid":uuid,"index":args.index,"fields":fields,"config":config})
        );
        return Ok(());
    }
    let source = args.source.context("missing source")?;
    let uuid = args.table_uuid.context("missing table UUID")?;
    if let Some(target) = args.target_file_mib {
        if let Some(path) = args.parquet_source {
            let mut input = siglake_storage::iceberg::bulk::ParquetSource::open(
                &path,
                args.first_row_group.unwrap_or(0),
                args.row_groups,
            )?
            .with_excluded_fields(args.exclude_source_field)?;
            while let Some(ack) = ice
                .append_parquet_source_group(
                    &args.index,
                    uuid,
                    &source,
                    &mut input,
                    target as usize * 1024 * 1024,
                    args.files_per_commit.unwrap_or(1) as usize,
                )
                .await?
            {
                println!("{}", serde_json::to_string(&ack)?);
            }
            return Ok(());
        }
        if args.unit_stdin {
            let source_stream = std::io::stdin();
            let mut units = FramedUnits::new(source_stream.lock()).peekable();
            while let Some(ack) = ice
                .append_bulk_stream_group(
                    &args.index,
                    uuid,
                    &source,
                    &mut units,
                    target as usize * 1024 * 1024,
                    args.files_per_commit.unwrap_or(1) as usize,
                )
                .await?
            {
                println!("{}", serde_json::to_string(&ack)?);
            }
            return Ok(());
        }
        let mut paths = args.inputs.as_slice();
        while !paths.is_empty() {
            let (ack, consumed) = ice
                .append_bulk_file_group(
                    &args.index,
                    uuid,
                    &source,
                    paths,
                    target as usize * 1024 * 1024,
                    args.files_per_commit.unwrap_or(1) as usize,
                )
                .await?;
            println!("{}", serde_json::to_string(&ack)?);
            paths = &paths[consumed..];
        }
        return Ok(());
    }
    let limit = (args.commit_mib as usize * 1024 * 1024).min(MAX_COMMIT_BYTES);
    let mut units = Vec::new();
    let mut bytes = 0usize;
    for path in args.inputs {
        let file = File::open(&path).with_context(|| format!("open {}", path.display()))?;
        let metadata = file.metadata()?;
        ensure!(
            metadata.is_file(),
            "expected a regular IPC file: {}",
            path.display()
        );
        let size = usize::try_from(metadata.len())?;
        ensure!(
            size <= MAX_UNIT_BYTES && size <= limit,
            "{} exceeds the IPC unit or commit limit",
            path.display()
        );
        if !units.is_empty() && (bytes + size > limit || units.len() >= 1024) {
            let ack = ice
                .append_bulk_units(&args.index, uuid, &source, std::mem::take(&mut units))
                .await?;
            println!("{}", serde_json::to_string(&ack)?);
            bytes = 0;
        }
        let mut ipc = Vec::with_capacity(size);
        file.take(size as u64 + 1).read_to_end(&mut ipc)?;
        ensure!(
            ipc.len() == size,
            "{} changed size while reading",
            path.display()
        );
        let name = path
            .file_name()
            .and_then(|n| n.to_str())
            .context("expected a UTF-8 unit filename")?
            .to_owned();
        units.push(BulkUnit { name, ipc });
        bytes += size;
    }
    if !units.is_empty() {
        let ack = ice
            .append_bulk_units(&args.index, uuid, &source, units)
            .await?;
        println!("{}", serde_json::to_string(&ack)?);
    }
    Ok(())
}

#[cfg(test)]
mod frames_tests {
    use super::*;

    #[test]
    fn reads_exact_payload_then_checks_the_end_count() {
        let mut input = FramedUnits::new(
            &b"{\"bytes\":4,\"name\":\"a\"}\nfoo\n{\"name\":\"b\",\"bytes\":1}\nx{\"end\":2}\n"[..],
        );
        assert_eq!(input.next().unwrap().unwrap().ipc, b"foo\n");
        assert_eq!(input.next().unwrap().unwrap().name, "b");
        assert!(input.next().is_none());
    }

    #[test]
    fn rejects_truncated_oversized_and_extra_input() {
        for bytes in [
            &b""[..],
            b"{\"end\":1}\n",
            b"{\"end\":0}\nx",
            b"{\"name\":\"a\",\"bytes\":7}\nshort",
            b"{\"name\":\"a\",\"bytes\":134217729}\n",
            b"{\"name\":\"a\",\"bytes\":1}\nx",
        ] {
            let mut frames = FramedUnits::new(bytes);
            assert!(frames.by_ref().any(|unit| unit.is_err()));
            assert!(frames.next().is_none());
        }
    }
}
