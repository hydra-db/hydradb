use crate::*;
use slatedb::DbTransaction;

impl SlateGraphStore {
    pub async fn validate_changing_write(&self) -> Result<()> {
        if self.mutation_state().await_durable_writes && self.writer()?.snapshot().is_ok() {
            return Ok(());
        }
        self.refresh_writer_fence().await
    }

    pub fn ensure_write_authority(&self, cell_id: &str, operation: &'static str) -> Result<()> {
        let span = tracing::info_span!(
            "writer.authority",
            hydradb.cell_id = %cell_id,
            error.class = tracing::field::Empty,
        );
        let _entered = span.enter();
        match &self.mutation_state().write_authority {
            GraphWriteAuthority::ReadOnly => Err(GraphError::WriteRequiresWriter {
                operation,
                cell_id: cell_id.to_string(),
            }),
            GraphWriteAuthority::Promotable | GraphWriteAuthority::Writer => self.writer().map(|_| ()),
        }
        .inspect_err(|error| {
            tracing::Span::current().record("error.class", error.class());
        })
    }

    pub async fn validate_write_fence_txn(&self, txn: &DbTransaction, cell_id: &str, operation: &'static str) -> Result<()> {
        if operation != "drop_cell" {
            let drop_marker = keys::cell_drop_marker(cell_id);
            let pending_drop_marker = keys::cell_drop_pending_marker(cell_id);
            let (dropped, pending) = tokio::join!(read_txn_remote(txn, &drop_marker), read_txn_remote(txn, &pending_drop_marker),);
            if dropped?.is_some() || pending?.is_some() {
                return Err(GraphError::CellDropped {
                    operation,
                    cell_id: cell_id.to_string(),
                });
            }
        }
        self.ensure_write_authority(cell_id, operation)
    }
}
