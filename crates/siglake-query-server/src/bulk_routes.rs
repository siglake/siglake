use std::path::PathBuf;
use std::time::Duration;

use axum::body::Body;
use axum::extract::{Extension, Path, State};
use axum::http::StatusCode;
use axum::Json;
use futures::TryStreamExt;
use siglake_storage::iceberg::bulk::{parquet_packet, BulkAck};
use tokio::sync::Semaphore;
use tokio_util::io::StreamReader;

use crate::{auth::CallerIdentity, error::ApiError, AppState};

static UPLOADS: Semaphore = Semaphore::const_new(8);

/// Publish bounded original Parquet row groups with table and source receipt verification.
#[utoipa::path(
    post, path="/api/v1/indexes/{id}/bulk/parquet", tag="indexes",
    params(("id"=String,Path,description="Mapped index name")),
    request_body(content=Vec<u8>,content_type="application/vnd.siglake.parquet-range"),
    responses((status=200,description="Durable source acknowledgements"),(status=400,description="Invalid source range"),(status=429,description="Import capacity unavailable"))
)]
pub async fn parquet(
    State(state): State<AppState>,
    Extension(identity): Extension<CallerIdentity>,
    Path(index): Path<String>,
    body: Body,
) -> Result<Json<Vec<BulkAck>>, ApiError> {
    if std::env::var("SIGLAKE_BULK_HTTP_INGEST").as_deref() != Ok("1") {
        return Err(ApiError::new_status(
            StatusCode::NOT_FOUND,
            "compressed source import is disabled",
        ));
    }
    let permit = UPLOADS
        .try_acquire()
        .map_err(|_| ApiError::too_many_requests("all source import slots are busy", 1, None))?;
    let ice = state
        .resolve_ice(&identity)
        .await
        .map_err(ApiError::internal)?;
    let spool = std::env::var_os("SIGLAKE_BULK_SPOOL")
        .map(PathBuf::from)
        .unwrap_or_else(std::env::temp_dir);
    let stream = StreamReader::new(body.into_data_stream().map_err(std::io::Error::other));
    let (opts, mut source) = tokio::time::timeout(
        Duration::from_secs(300),
        parquet_packet::receive(stream, &spool),
    )
    .await
    .map_err(|_| ApiError::new_status(StatusCode::REQUEST_TIMEOUT, "source upload timed out"))?
    .map_err(|e| ApiError::bad_request(e.to_string()))?;
    // A fully received request can finish its durable commit if the client loses its connection.
    // Hold capacity through that commit, and leave network reactor threads available for uploads.
    let runtime = tokio::runtime::Handle::current();
    let acks = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        runtime.block_on(async move {
            let mut acks = Vec::new();
            while let Some(ack) = ice
                .append_parquet_source_group(
                    &index,
                    opts.table_uuid,
                    &opts.source,
                    &mut source,
                    opts.target_file_mib as usize * 1024 * 1024,
                    opts.files_per_commit,
                )
                .await?
            {
                acks.push(ack);
            }
            Ok::<_, anyhow::Error>(acks)
        })
    })
    .await
    .map_err(ApiError::internal)?
    .map_err(ApiError::internal)?;
    Ok(Json(acks))
}
