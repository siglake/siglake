use std::fs::File;
use std::io::Read;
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
    #[arg(long,conflicts_with_all=["source","table_uuid","inputs"])]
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
    /// Uncompressed Arrow IPC files named by the source's stable unit IDs.
    #[arg(value_name="FILE",required_unless_present="describe",num_args=1..)]
    inputs: Vec<PathBuf>,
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
