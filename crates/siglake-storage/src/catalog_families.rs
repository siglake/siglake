//! Consolidate optional file properties in a registered immutable Puffin object.
use crate::iceberg::IcebergContext;
use anyhow::{ensure, Result};
use iceberg::transaction::{ApplyTransactionAction, PackCatalogFamilies, Transaction};
use uuid::Uuid;

impl IcebergContext {
    /// Publish a metadata-only snapshot with query-selectable statistics families.
    pub async fn pack_table_statistics(&self, index: &str, uuid: Uuid) -> Result<Option<i64>> {
        let ident = self.index_table_ident(index);
        let table = self.catalog().load_table(&ident).await?;
        let meta = table.metadata();
        ensure!(
            meta.uuid() == uuid,
            "table incarnation differs from the requested index"
        );
        let snapshot = iceberg::transaction::reserve_snapshot_id(&table);
        let tx = PackCatalogFamilies::new(snapshot).apply(Transaction::new(&table))?;
        let updated = tx.commit(self.catalog().as_ref()).await?;
        if updated.metadata().current_snapshot_id() != Some(snapshot) {
            return Ok(None);
        }
        self.invalidate_cached_table(&ident).await;
        Ok(Some(snapshot))
    }
}
