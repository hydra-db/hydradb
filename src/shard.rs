use super::*;

#[cfg(feature = "datafusion-cypher-engine")]
pub mod datafusion_cypher;

#[cfg(feature = "opencypher")]
mod degree_procedure;
#[cfg(feature = "experimental-cypher-engine")]
mod experimental_cypher;
#[cfg(feature = "opencypher")]
mod gds_procedure;
#[cfg(feature = "opencypher")]
mod graph_plan;

mod lifecycle;
mod maintenance;
#[cfg(feature = "opencypher")]
mod path_procedure;
mod query;
#[cfg(feature = "opencypher")]
mod query_optimizer;
pub(crate) mod topology_tail;

mod write;
pub(crate) mod write_pipeline;

pub(crate) mod xlog;

/// Graph-index work that can contribute to one query's execution profile.
///
/// The same closed vocabulary selects the shard-level latency histogram and
/// the request-local profile field, so the two views cannot classify a phase
/// differently.
#[derive(Clone, Copy, Debug)]
pub(crate) enum GraphIndexProfileStage {
    GenerationLoad,
    GenerationDecode,
    GenerationCompile,
    WalOverlay,
}

impl GraphShard {
    pub(crate) fn record_graph_index_profile_stage(&self, stage: GraphIndexProfileStage, elapsed: std::time::Duration) {
        match stage {
            GraphIndexProfileStage::GenerationLoad => self.operation_metrics.graph_index_generation_load_latency.record(elapsed),
            GraphIndexProfileStage::GenerationDecode => self.operation_metrics.graph_index_generation_decode_latency.record(elapsed),
            GraphIndexProfileStage::GenerationCompile => self.operation_metrics.graph_index_generation_compile_latency.record(elapsed),
            GraphIndexProfileStage::WalOverlay => self.operation_metrics.graph_index_wal_overlay_latency.record(elapsed),
        }
        #[cfg(feature = "experimental-cypher-engine")]
        experimental_cypher::record_graph_index_profile_stage(stage, elapsed);
    }

    pub(crate) fn record_graph_index_generation_load_bytes(&self, bytes: usize) {
        let bytes = bytes as u64;
        self.operation_metrics
            .graph_index_generation_load_bytes
            .fetch_add(bytes, std::sync::atomic::Ordering::Relaxed);
        #[cfg(feature = "experimental-cypher-engine")]
        experimental_cypher::record_graph_index_generation_load_bytes(bytes);
    }
}

#[cfg(feature = "experimental-cypher-engine")]
pub(crate) use experimental_cypher::{PlannerStatisticsCache, PlannerStatisticsHintFailure, PlannerStatisticsHints};
pub(crate) use query::QueryBudget;
#[cfg(feature = "opencypher")]
pub(crate) use write::{RelationshipMetadataUpdate, StatementRelationshipDeletes, WriteBackOutcome};
