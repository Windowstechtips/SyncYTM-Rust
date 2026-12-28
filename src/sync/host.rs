//! Who stands in for the owner while they are away.

use crate::models::PeerInfo;
use std::collections::HashSet;

/// Every client must reach the same answer, so ids are compared as plain bytes, like the web app.
pub fn elect_acting_host<'a>(
    members: impl IntoIterator<Item = &'a PeerInfo>,
    owner_id: &str,
    remotes: &HashSet<String>,
) -> Option<PeerInfo> {
    let candidates: Vec<&PeerInfo> = members.into_iter().filter(|m| m.peer_id != owner_id).collect();
    let trusted: Vec<&PeerInfo> = candidates.iter().copied().filter(|m| remotes.contains(&m.user_email)).collect();
    let pool = if trusted.is_empty() { candidates } else { trusted };
    pool.into_iter().min_by(|a, b| a.peer_id.cmp(&b.peer_id)).cloned()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn prefers_people_with_control_then_lowest_id() {
        let p = |id: &str| PeerInfo { peer_id: id.into(), user_email: format!("{id}@x"), username: id.into() };
        let members = [p("c"), p("a"), p("b"), p("owner")];
        let none = HashSet::new();
        assert_eq!(elect_acting_host(&members, "owner", &none).unwrap().peer_id, "a");
        let remotes = HashSet::from(["c@x".to_string(), "owner@x".to_string()]);
        assert_eq!(elect_acting_host(&members, "owner", &remotes).unwrap().peer_id, "c");
        assert!(elect_acting_host(&[p("owner")], "owner", &none).is_none());
    }
}
