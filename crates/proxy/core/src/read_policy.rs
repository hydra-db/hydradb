/// Where reads go, the same `GRAPH_READ_ROUTING` knob graph-node reads. Behind
/// the proxy the nodes' own setting does nothing, since the proxy answers
/// ROUTE, so the proxy carries it.
///
/// `gds.*` calls carry catalog state keyed by graph name, so a read can land
/// on any node after the project call that named it. graph-node makes that
/// work by keeping each projection as a durable record in the cell: project
/// writes it, drop deletes it, and every node reads it. Routing that looked at
/// the query could pin a graph name to one node instead, and then that record,
/// with its write on project and its delete on drop, could go.
#[derive(Clone, Copy, Debug, Default, Eq, PartialEq)]
pub enum ReadPolicy {
    /// Any node, least units in flight first. Default, as on graph-node.
    #[default]
    Fleet,
    /// The cell's owner, like a write.
    Owner,
}

impl ReadPolicy {
    /// Parse with graph-node's spelling and default: trimmed, case-insensitive,
    /// absent or empty means `fleet`.
    pub fn parse(value: Option<&str>) -> Result<Self, String> {
        match value.map(|value| value.trim().to_ascii_lowercase()).as_deref() {
            None | Some("") | Some("fleet") => Ok(Self::Fleet),
            Some("owner") => Ok(Self::Owner),
            Some(_) => Err(format!(
                "invalid GRAPH_READ_ROUTING={}; expected owner or fleet",
                value.unwrap_or_default().trim()
            )),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fleet => "fleet",
            Self::Owner => "owner",
        }
    }
}
