mod admin;
mod event_kinds;
mod events;
mod topics;
mod ws;

pub(crate) use event_kinds::kind_not_allowed;
pub use event_kinds::EventKindAllowList;
pub use event_kinds::ALLOW_ALL;
pub(crate) use events::NOT_THE_LEADER;
pub use ws::DEFAULT_SUBSCRIPTION_LAG_LIMIT;
pub use ws::DEFAULT_WS_UNTIL_GRACE;

use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::RwLock;
use std::time::Duration;

use axum::async_trait;
use axum::body::Body;
use axum::extract::DefaultBodyLimit;
use axum::extract::FromRequestParts;
use axum::extract::RawPathParams;
use axum::extract::Request;
use axum::http::header::InvalidHeaderValue;
use axum::http::header::CONTENT_TYPE;
use axum::http::request::Parts;
use axum::http::HeaderValue;
use axum::http::StatusCode;
use axum::middleware::Next;
use axum::response::IntoResponse;
use axum::response::Response;
use axum::Router;
use event_sorcerer_sdk::bundle;
use event_sorcerer_sdk::bundle::socket::GROUP;
use event_sorcerer_sdk::bundle::socket::LEADER;
use event_sorcerer_sdk::bundle::socket::VOTERS;
use event_sorcerer_sdk::bundle::Part;
use event_sorcerer_sdk::types::GroupId;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::EventSorcererNode;

use crate::query::QueryLanguage;

pub(crate) use events::message_from_request;

/// Where this instance mounts `event_sorcerer_sdk::raft_router`'s peer-RPC routes by default. Purely
/// `api`'s own choice — the SDK has no opinion on it (see the issue's Grill Log) — and every
/// peer's `Node.base_url` must actually match wherever that peer chose to mount, which need not
/// be this constant. Each group's routes go under it at `/{group-id}`; see [`raft_mount`].
pub const DEFAULT_RAFT_PREFIX: &str = "/raft";

/// Where one group's RAFT routes are mounted under `raft_prefix`.
pub fn raft_mount(raft_prefix: &str, group: GroupId) -> String {
    format!("{}/{group}", raft_prefix.trim_end_matches('/'))
}

/// The groups this instance runs, by id, and whether each is being served.
///
/// Every route below names its group, and answers 404 for a group this instance does not run.
/// A group that bootstrap refused (see `crate::spawn_bootstrap`) stays in the table so that its
/// routes can say why, with a 503, rather than answering as if the group were unknown.
#[derive(Clone)]
pub struct Groups(Arc<RwLock<BTreeMap<GroupId, GroupState>>>);

/// A group's node, and the reason it is refused, if it is. The node is kept either way, because
/// it keeps running, and [`router`] mounts every group's RAFT routes whatever its state.
struct GroupState {
    node: Arc<EventSorcererNode>,
    refused: Option<String>,
}

impl Groups {
    /// One entry per node, keyed by the group the node was created for.
    pub fn new(nodes: impl IntoIterator<Item = Arc<EventSorcererNode>>) -> Self {
        let table = nodes
            .into_iter()
            .map(|node| {
                (
                    node.group_id,
                    GroupState {
                        node,
                        refused: None,
                    },
                )
            })
            .collect();
        Self(Arc::new(RwLock::new(table)))
    }

    /// Stop serving `group`, for `reason`. Its node keeps running, but no request reaches it,
    /// on its RAFT routes or any other, until the process restarts.
    pub fn refuse(&self, group: GroupId, reason: impl Into<String>) {
        let mut table = self.0.write().unwrap_or_else(|e| e.into_inner());
        if let Some(state) = table.get_mut(&group) {
            state.refused = Some(reason.into());
        }
    }

    /// The node serving `group`, or the response that says why there is none.
    pub fn node(&self, group: GroupId) -> Result<Arc<EventSorcererNode>, (StatusCode, String)> {
        let table = self.0.read().unwrap_or_else(|e| e.into_inner());
        let state = table.get(&group).ok_or_else(|| {
            (
                StatusCode::NOT_FOUND,
                format!("this instance does not run group {group}"),
            )
        })?;
        match &state.refused {
            Some(reason) => Err((
                StatusCode::SERVICE_UNAVAILABLE,
                format!("group {group} is refused on this instance: {reason}"),
            )),
            None => Ok(state.node.clone()),
        }
    }

    /// Every group's node, refused or not.
    fn nodes(&self) -> Vec<Arc<EventSorcererNode>> {
        let table = self.0.read().unwrap_or_else(|e| e.into_inner());
        table.values().map(|state| state.node.clone()).collect()
    }
}

/// The node for the request's `{group}` path segment.
pub(crate) struct GroupNode(pub Arc<EventSorcererNode>);

#[async_trait]
impl FromRequestParts<Groups> for GroupNode {
    type Rejection = Response;

    async fn from_request_parts(parts: &mut Parts, groups: &Groups) -> Result<Self, Response> {
        let params = RawPathParams::from_request_parts(parts, groups)
            .await
            .map_err(IntoResponse::into_response)?;
        let raw = params
            .iter()
            .find_map(|(name, value)| (name == "group").then_some(value))
            .ok_or_else(|| {
                (
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "this route has no {group} path parameter",
                )
                    .into_response()
            })?;
        let group: GroupId = raw.parse().map_err(|e| {
            (
                StatusCode::NOT_FOUND,
                format!("this instance does not run group {raw:?}, which is not a uuid: {e}"),
            )
                .into_response()
        })?;
        groups
            .node(group)
            .map(GroupNode)
            .map_err(IntoResponse::into_response)
    }
}

/// One HTTP surface for every group's RAFT peer traffic, admin operations, publishing, event
/// reads and the client WebSocket — not one server or port per group. Each route names its group,
/// except the WebSocket at `/ws/v1`, whose messages name theirs; each group's peer-RPC routes are
/// nested at [`raft_mount`]`(raft_prefix, group)`. `raft_prefix` is `api`'s own choice; the SDK
/// itself is agnostic to it. `max_bundle_bytes` bounds the publish route and the WebSocket's
/// publishes, and nothing else, identically for every group.
///
/// Three route groups with genuinely different needs, which is why this is not one router-wide
/// layer:
///
/// - **The publish route, `/events/v1/{group}`,** takes `max_bundle_bytes`, or no limit when it
///   is `None`. The `api` binary always passes a value, the largest of its groups' limits,
///   because `--max-bundle-bytes` has a default. This is the ingress the limit is *about*. The WebSocket applies the same limit to
///   the body of each `publish` document (see `ws`).
/// - **Admin routes** keep axum's 2 MB default, which also bounds a bootstrap bundle sent to
///   `/cluster/{group}/init`. They have nothing to do with ordinary publishing, so a router-wide
///   `disable()` would strip their only guard and let one unauthenticated request buffer
///   without bound.
/// - **RAFT peer routes** have their limit removed. A follower must never refuse an entry its
///   leader already accepted: `send_rpc` maps the 413 to a network error, openraft retries
///   forever, the entry never reaches quorum, and every later write queues behind it — a
///   permanent replication stall a restart just replays. The leader's Gate 1 is the real gate,
///   and peer traffic is already inside the deployment's trust boundary. One `append` request
///   can also carry many entries, so its body can be far larger than any one bundle.
///
/// Layer placement is load-bearing, not stylistic. `Router::layer` applies only to routes already
/// added, so a layer added before `.nest(...)` silently misses every nested route. Each group's
/// layers go on that group's own `raft_router` before it is nested, which covers all of its
/// routes and nothing else.
///
/// One layer is the exception: it covers the whole router, because it must also reach the
/// responses that axum produces itself. It adds `es-meta-group`, `es-meta-leader` and
/// `es-meta-voters` (CONTEXT.md, `es-meta-` headers) to every response of a route that names a
/// group. It is added after the `.nest(...)` loop, so that it covers the nested RAFT routes too.
///
/// Only groups in `groups` when this is called get RAFT routes. A refused group keeps its mount,
/// and its RAFT routes answer 503 with the reason.
///
/// `event_kinds`, when present, refuses a bundle on the publish route, or published on the
/// WebSocket, with a 400 (`rejected` on the WebSocket) if any part's `es-event-kind` matches none
/// of its patterns. `None` leaves the check out entirely, for a deployment where nothing
/// untrusted reaches the write path (`docs/adr/0009-publish-checks-are-optional-middleware.md`).
/// The `api` binary passes `None` when `--allowed-event-kinds` contains `*`, which is its
/// default.
///
/// `subscription_lag_limit` is how many events a live WebSocket subscription may fall behind
/// before it is dropped with `lagged`; [`DEFAULT_SUBSCRIPTION_LAG_LIMIT`] is the default.
///
/// `ws_until_grace` is how long past a time `until` a WebSocket subscription waits for an event
/// stamped after it before it ends anyway; [`DEFAULT_WS_UNTIL_GRACE`] is the default.
///
/// This installs [`default_query_language`](crate::query::default_query_language) for entry
/// filtering and selection; [`router_with_query_language`] takes another.
pub fn router(
    groups: Groups,
    raft_prefix: &str,
    max_bundle_bytes: Option<usize>,
    event_kinds: Option<EventKindAllowList>,
    subscription_lag_limit: u64,
    ws_until_grace: Duration,
) -> Router {
    router_with_query_language(
        groups,
        raft_prefix,
        max_bundle_bytes,
        event_kinds,
        subscription_lag_limit,
        ws_until_grace,
        crate::query::default_query_language(),
    )
}

/// [`router`] with `query_language` as the language that filters and selects entries on the topic
/// reads and the WebSocket `subscribe` (see [`crate::query`]).
pub fn router_with_query_language(
    groups: Groups,
    raft_prefix: &str,
    max_bundle_bytes: Option<usize>,
    event_kinds: Option<EventKindAllowList>,
    subscription_lag_limit: u64,
    ws_until_grace: Duration,
    query_language: Arc<dyn QueryLanguage>,
) -> Router {
    let event_kinds = event_kinds.map(Arc::new);
    let mut app = Router::new()
        .merge(admin::router())
        .merge(events::router(max_bundle_bytes, event_kinds.clone()))
        .merge(topics::router(query_language.clone()))
        .merge(ws::router(
            max_bundle_bytes,
            event_kinds,
            subscription_lag_limit,
            ws_until_grace,
            query_language,
        ))
        .with_state(groups.clone());
    for node in groups.nodes() {
        let group = node.group_id;
        let serving = groups.clone();
        app = app.nest(
            &raft_mount(raft_prefix, group),
            event_sorcerer_sdk::raft_router(node)
                .layer(DefaultBodyLimit::disable())
                .layer(axum::middleware::from_fn(
                    move |request: Request, next: Next| {
                        let serving = serving.clone();
                        async move {
                            match serving.node(group) {
                                Ok(_) => next.run(request).await,
                                Err(refusal) => refusal.into_response(),
                            }
                        }
                    },
                )),
        );
    }
    let raft_prefix = raft_prefix.trim_end_matches('/').to_string();
    app.layer(axum::middleware::from_fn(
        move |request: Request, next: Next| {
            let groups = groups.clone();
            let raft_prefix = raft_prefix.clone();
            async move {
                let group = route_group(request.uri().path(), &raft_prefix);
                let mut response = next.run(request).await;
                if let Some(group) = group {
                    for (name, value) in group_meta(&groups, group) {
                        match HeaderValue::from_str(&value) {
                            Ok(value) => {
                                response.headers_mut().insert(name, value);
                            }
                            Err(error) => {
                                tracing::warn!(header = name, %error, "not a valid header value");
                            }
                        }
                    }
                }
                response
            }
        },
    ))
}

/// The group that a request path names, if it is a route of a group: `/events/v1/{group}`,
/// `/topics/v1/{group}/...`, `/cluster/{group}/...` or `{raft_prefix}/{group}/...`.
fn route_group(path: &str, raft_prefix: &str) -> Option<GroupId> {
    let mut segments = path.trim_start_matches('/').split('/');
    let first = segments.next()?;
    let raw = match first {
        "events" | "topics" => {
            segments.next().filter(|version| *version == "v1")?;
            segments.next()?
        }
        "cluster" => segments.next()?,
        _ => path
            .strip_prefix(raft_prefix)?
            .strip_prefix('/')?
            .split('/')
            .next()?,
    };
    raw.parse().ok()
}

/// The `es-meta-` headers that describe `group` on a response: `es-meta-group` always, and
/// `es-meta-leader` and `es-meta-voters` only while this instance serves the group.
fn group_meta(groups: &Groups, group: GroupId) -> Vec<(&'static str, String)> {
    match groups.node(group) {
        Ok(node) => node_meta(&node),
        Err(_) => vec![(GROUP, group.to_string())],
    }
}

/// The `es-meta-` headers that describe `node`'s group: `es-meta-group`, plus `es-meta-leader` and
/// `es-meta-voters` when `node` knows an address for them. Each address is the origin of the
/// member's `base_url` (scheme, host and port, no path), which is what the 307 `Location`
/// resolves to. The `base_url` itself is the raft RPC base and carries `/raft/<group>`.
pub(crate) fn node_meta(node: &EventSorcererNode) -> Vec<(&'static str, String)> {
    let topology = node.topology();
    let mut meta = vec![(GROUP, node.group_id.to_string())];
    if let Some(leader) = topology.leader {
        meta.push((LEADER, origin(&leader)));
    }
    if !topology.voters.is_empty() {
        let voters: Vec<String> = topology.voters.iter().map(origin).collect();
        meta.push((VOTERS, voters.join(", ")));
    }
    meta
}

/// The origin of `member`'s advertised `base_url`, such as `http://host:8080`.
fn origin(member: &Node) -> String {
    member.base_url().origin().ascii_serialization()
}

/// Several parts as one `multipart/mixed` response. The publish response and the topic reads
/// share it.
pub(crate) fn mixed_response(parts: &[Part]) -> Result<Response, InvalidHeaderValue> {
    let (content_type, body) = bundle::encode_mixed(parts);
    let mut response = Response::new(Body::from(body));
    response
        .headers_mut()
        .insert(CONTENT_TYPE, HeaderValue::from_str(&content_type)?);
    Ok(response)
}
