//! The view of a catch-up and the one matcher that every catch-up path shares.

/// The event types a view selects.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TypeFilter<'a> {
    /// Every stored type: a REST or GraphQL catch-up without `types`.
    Every,
    /// Exactly these types. An empty list selects nothing: a WebSocket opened without `types`
    /// replays nothing.
    Only(&'a [&'a str]),
}

/// The project part of a view.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectScope<'a> {
    /// Every notification of the types, project-scoped ones included: a REST or GraphQL catch-up
    /// with neither `projectId` nor `withoutProject`. A stream's view is never `All`.
    All,
    /// The view of a stream opened without `projectId`, or REST `withoutProject=true`.
    UserOnly,
    /// The view of a stream opened with this `projectId`, or REST with it.
    Project(&'a str),
}

/// What a catch-up or a replay selects for one owner (decision D11).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct View<'a> {
    /// The event types of the view.
    pub types: TypeFilter<'a>,
    /// The project part of the view.
    pub project: ProjectScope<'a>,
}

impl TypeFilter<'_> {
    fn selects(self, event_type: &str) -> bool {
        match self {
            Self::Every => true,
            Self::Only(types) => types.contains(&event_type),
        }
    }
}

impl ProjectScope<'_> {
    /// An event with no project reaches every view of its owner. An event with a project reaches the
    /// view that carries the same project, and the view `All`; never the user-only view or another
    /// project.
    fn selects(self, event_project: Option<&str>) -> bool {
        match (event_project, self) {
            (None, _) | (Some(_), Self::All) => true,
            (Some(_), Self::UserOnly) => false,
            (Some(event), Self::Project(project)) => event == project,
        }
    }
}

/// Whether a stored notification of `event_type` and `event_project` belongs to `view`.
///
/// This is the rule of the scope table of `docs/streaming-protocol.md`, applied to what the history
/// stored, so that a replay and a catch-up on REST and GraphQL select exactly what live delivery
/// would have delivered. Types and projects are compared byte for byte.
#[must_use]
pub fn matches(view: &View<'_>, event_type: &str, event_project: Option<&str>) -> bool {
    view.types.selects(event_type) && view.project.selects(event_project)
}

#[cfg(test)]
mod tests;
