//! The client against a real `api` server, which serves one bootstrapped single-member group on a
//! port that the OS picks.

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;

use api::routes::Groups;
use event_sorcerer_client_sdk as es;
use event_sorcerer_sdk::ttl::TtlManager;
use event_sorcerer_sdk::types::Node;
use event_sorcerer_sdk::{EventSorcererNode, NodeConfig, RaftTimeouts};
use event_sorcerer_wire::document::write_document;
use event_sorcerer_wire::document::Document;
use futures::SinkExt;
use futures::StreamExt;
use tokio_tungstenite::tungstenite::Message;
use uuid::Uuid;

const GROUP: &str = "019f6923-0000-7000-8000-0000000000c1";

/// How long to wait for the server.
const TIMEOUT: Duration = Duration::from_secs(30);

struct Server {
    url: String,
    node: Arc<EventSorcererNode>,
    _server: tokio::task::JoinHandle<()>,
}

fn group() -> es::GroupId {
    GROUP.parse().expect("a UUID")
}

async fn serve(storage_root: &Path) -> Server {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let addr = listener.local_addr().expect("local addr").to_string();
    let base_url = url::Url::parse(&format!(
        "http://{addr}{}",
        api::routes::raft_mount(api::routes::DEFAULT_RAFT_PREFIX, group())
    ))
    .expect("url");
    let node = Arc::new(
        EventSorcererNode::new(NodeConfig {
            group_id: group(),
            instance_id: Uuid::now_v7(),
            base_url: Node::new(base_url).expect("valid RAFT URL"),
            storage: api::platform_storage(storage_root, group()).expect("storage"),
            raft_timeouts: RaftTimeouts::default(),
            checkpoints: Default::default(),
        })
        .await
        .expect("open node"),
    );
    let app = api::routes::router(
        Groups::new(vec![node.clone()]),
        api::routes::DEFAULT_RAFT_PREFIX,
        Some(1024 * 1024),
        None,
        api::routes::DEFAULT_SUBSCRIPTION_LAG_LIMIT,
        api::routes::DEFAULT_WS_UNTIL_GRACE,
    );
    let server = tokio::spawn(async move {
        let _ = axum::serve(listener, app).await;
    });
    node.bootstrap(BTreeMap::from([node.self_as_member()]))
        .await
        .expect("bootstrap");
    tokio::time::timeout(Duration::from_secs(10), async {
        while node.metrics().current_leader.is_none() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the single member did not become leader");
    Server {
        url: format!("http://{addr}"),
        node,
        _server: server,
    }
}

fn user_event(topic: &str, body: &str) -> es::UserEvent {
    es::event(
        es::UserKind::new("test.happened").expect("a user kind"),
        topic,
    )
    .body(body)
    .ttl(None)
    .build()
    .expect("a built event")
}

async fn next(subscription: &mut es::Subscription) -> es::Event {
    tokio::time::timeout(TIMEOUT, subscription.next())
        .await
        .expect("an event in time")
        .expect("the subscription is open")
        .expect("the connection is open")
}

/// Declares the topic registry and the projection type `widgets`. Only the group's first entry
/// may declare the registry, so this must be the first publish to the group.
async fn declare_widgets(connection: &es::Connection) {
    let created = |name: &str| -> es::Publishable {
        es::system_event(es::SystemKind::TopicCreated, GROUP)
            .body(format!(
                r#"{{"name":"{name}","asProjection":true,"ttl":null,"tombstoneTtl":null}}"#
            ))
            .ttl(None)
            .build()
            .expect("a built event")
            .into()
    };
    connection
        .send_events(group(), vec![created("es.topics"), created("widgets")])
        .await
        .expect("declare")
        .into_result()
        .expect("applied");
}

fn applied_index(published: &es::Published, part: usize) -> u64 {
    match &published.parts[part].outcome {
        es::Outcome::Applied {
            position: Some(position),
        } => position.index,
        other => panic!("part {part} was not applied: {other:?}"),
    }
}

#[tokio::test]
async fn a_subscription_that_asks_receives_an_expiry_notice() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let connection = es::connect(&server.url).await.expect("connect");
    let options = es::SubscribeOptions {
        expiries: true,
        ..Default::default()
    };
    let mut orders = connection
        .subscribe(group(), Uuid::now_v7(), "orders", options)
        .expect("subscribe");
    assert_eq!(
        next(&mut orders).await,
        es::Event::Meta(es::MetaEvent::CaughtUp)
    );

    let event = es::event(
        es::UserKind::new("test.happened").expect("a user kind"),
        "orders",
    )
    .body("short-lived")
    .ttl(Some(Duration::from_millis(200)))
    .build()
    .expect("a built event");
    let published = connection
        .send_events(group(), vec![event.clone().into()])
        .await
        .expect("publish");
    let es::Event::User(delivered) = next(&mut orders).await else {
        panic!("a user event");
    };
    assert_eq!(delivered.id(), event.id());

    tokio::time::sleep(Duration::from_millis(400)).await;
    TtlManager::new(server.node.clone())
        .run_once()
        .await
        .expect("ttl pass");

    assert_eq!(
        next(&mut orders).await,
        es::Event::Meta(es::MetaEvent::EventExpired {
            id: event.id(),
            topic: "orders".to_string(),
            index: applied_index(&published, 0),
            part: 0,
        })
    );
}

#[tokio::test]
async fn publishes_then_reads_back_through_a_subscription_and_acks() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let connection = es::connect(&server.url).await.expect("connect");

    let first = user_event("orders", "one");
    let published = connection
        .send_events(group(), vec![first.clone().into()])
        .await
        .expect("publish");
    assert_eq!(published.group, group());
    assert_eq!(published.parts.len(), 1);
    assert_eq!(published.parts[0].id, first.id());
    let first_index = applied_index(&published, 0);

    let bundle = vec![
        user_event("orders", "two").into(),
        user_event("orders", "three").into(),
    ];
    let published = connection
        .send_events(group(), bundle)
        .await
        .expect("publish a bundle");
    assert_eq!(applied_index(&published, 0), applied_index(&published, 1));

    let mut orders = connection
        .subscribe(
            group(),
            Uuid::now_v7(),
            "orders",
            es::SubscribeOptions::default(),
        )
        .expect("subscribe");
    let es::Event::User(delivered) = next(&mut orders).await else {
        panic!("a user event");
    };
    assert_eq!(delivered.id(), first.id());
    assert_eq!(delivered.body(), b"one");
    assert_eq!(delivered.topic(), "orders");
    assert_eq!(delivered.log_index(), Some(first_index));
    assert_eq!(delivered.part(), Some(0));
    assert!(delivered.ingested_at().is_some());
    let positions = delivered.positions().expect("es-positions");
    assert_eq!(positions.last().map(|p| p.group), Some(group()));

    for body in [&b"two"[..], b"three"] {
        let es::Event::User(event) = next(&mut orders).await else {
            panic!("a user event");
        };
        assert_eq!(event.body(), body);
    }
    assert_eq!(
        next(&mut orders).await,
        es::Event::Meta(es::MetaEvent::CaughtUp)
    );

    let mut everything = connection
        .subscribe(
            group(),
            Uuid::now_v7(),
            es::Scope::WholeGroup,
            Default::default(),
        )
        .expect("subscribe");

    let follow_on = user_event("orders", "handled");
    let acked = orders
        .ack(&delivered, vec![follow_on.clone().into()])
        .await
        .expect("ack");
    assert_eq!(acked.parts.len(), 2);
    assert_eq!(applied_index(&acked, 0), applied_index(&acked, 1));

    // The ack precedes the follow-on in the bundle, so the topic's subscriber would see it
    // first if the ack were on `orders`.
    let es::Event::User(handled) = next(&mut orders).await else {
        panic!("the follow-on, not the ack");
    };
    assert_eq!(handled.id(), follow_on.id());

    // A whole-group subscriber does receive the ack, on `es.acks`.
    let ack = loop {
        match next(&mut everything).await {
            es::Event::System(event) if *event.kind() == es::SystemKind::Ack => break event,
            es::Event::Meta(es::MetaEvent::Error(error)) => panic!("{error}"),
            _ => {}
        }
    };
    assert_eq!(ack.topic(), es::ACKS_TOPIC);
    assert_eq!(
        ack.links().get(es::ACKED_LINK),
        Some(&delivered.id().to_string())
    );
    assert_eq!(
        everything.ack(&ack, Vec::new()).await,
        Err(es::PublishError::AckOfAck)
    );
}

/// A consumer's next subscription starts after the highest event that it acked, and its acks name
/// it. A `since` overrides that for one subscription.
#[tokio::test]
async fn a_consumer_resumes_after_what_it_acked() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let connection = es::connect(&server.url).await.expect("connect");
    let events: Vec<_> = ["a", "b", "c"]
        .into_iter()
        .map(|body| user_event("resume", body))
        .collect();
    for event in &events {
        connection
            .send_events(group(), vec![event.clone().into()])
            .await
            .expect("publish");
    }
    let consumer = Uuid::now_v7();

    let mut first = connection
        .subscribe(group(), consumer, "resume", Default::default())
        .expect("subscribe");
    assert_eq!(first.consumer(), Some(consumer));
    let mut acks = connection
        .subscribe(group(), Uuid::now_v7(), es::ACKS_TOPIC, Default::default())
        .expect("subscribe");
    let mut delivered = Vec::new();
    for _ in 0..2 {
        let es::Event::User(event) = next(&mut first).await else {
            panic!("a user event");
        };
        delivered.push(event);
    }
    first
        .ack(&delivered[1], Vec::new())
        .await
        .expect("ack")
        .into_result()
        .expect("applied");
    drop(first);

    let ack = loop {
        match next(&mut acks).await {
            es::Event::System(event) => break event,
            es::Event::Meta(es::MetaEvent::Error(error)) => panic!("{error}"),
            _ => {}
        }
    };
    let consumer_text = consumer.to_string();
    assert_eq!(
        ack.headers().get("es-consumer"),
        Some(consumer_text.as_str())
    );

    let mut resumed = connection
        .subscribe(group(), consumer, "resume", Default::default())
        .expect("subscribe");
    let es::Event::User(event) = next(&mut resumed).await else {
        panic!("a user event");
    };
    assert_eq!(event.id(), events[2].id());

    let since = es::SubscribeOptions {
        since: Some(es::Since {
            index: delivered[0].log_index().expect("in the log"),
            part: delivered[0].part(),
        }),
        ..Default::default()
    };
    let mut overridden = connection
        .subscribe(group(), consumer, "resume", since)
        .expect("subscribe");
    let es::Event::User(event) = next(&mut overridden).await else {
        panic!("a user event");
    };
    assert_eq!(event.id(), events[1].id());
}

#[tokio::test]
async fn a_bounded_subscription_ends_with_end() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let connection = es::connect(&server.url).await.expect("connect");
    for body in ["a", "b"] {
        connection
            .send_events(group(), vec![user_event("bounded", body).into()])
            .await
            .expect("publish");
    }

    let options = es::SubscribeOptions {
        length: Some(1),
        ..Default::default()
    };
    let mut bounded = connection
        .subscribe(group(), Uuid::now_v7(), "bounded", options)
        .expect("subscribe");
    let es::Event::User(event) = next(&mut bounded).await else {
        panic!("a user event");
    };
    assert_eq!(event.body(), b"a");
    assert_eq!(
        next(&mut bounded).await,
        es::Event::Meta(es::MetaEvent::End)
    );
    let after = tokio::time::timeout(TIMEOUT, bounded.next())
        .await
        .expect("the stream ends in time");
    assert_eq!(after, None);
}

#[tokio::test]
async fn an_unknown_group_ends_a_subscription_and_refuses_a_publish() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let connection = es::connect(&server.url).await.expect("connect");
    let unknown = Uuid::now_v7();

    let mut subscription = connection
        .subscribe(
            unknown,
            Uuid::now_v7(),
            es::Scope::WholeGroup,
            Default::default(),
        )
        .expect("subscribe");
    let es::Event::Meta(es::MetaEvent::Error(error)) = next(&mut subscription).await else {
        panic!("an error");
    };
    assert_eq!(error.code, es::ErrorCode::UnknownGroup);
    assert_eq!(subscription.next().await, None);

    let refused = connection
        .send_events(unknown, vec![user_event("t", "x").into()])
        .await;
    let Err(es::PublishError::Refused(error)) = refused else {
        panic!("a refusal: {refused:?}");
    };
    assert_eq!(error.code, es::ErrorCode::UnknownGroup);
    assert_eq!(
        connection.send_events(group(), Vec::new()).await,
        Err(es::PublishError::NoEvents)
    );
}

#[tokio::test]
async fn notify_to_acks_each_event_and_pending_event_polls() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let connection = es::connect(&server.url).await.expect("connect");
    let event = user_event("jobs", "work");
    connection
        .send_events(group(), vec![event.clone().into()])
        .await
        .expect("publish");

    // The callback, on a whole-group subscription, acks every user event and every ack. The
    // acks land on `es.acks`, where a second subscription sees them. The task acks no ack, so
    // the whole-group subscriber does not loop.
    let mut watcher = connection
        .subscribe(group(), Uuid::now_v7(), es::ACKS_TOPIC, Default::default())
        .expect("subscribe");
    let notified = Uuid::now_v7();
    let everything = connection
        .subscribe(group(), notified, es::Scope::WholeGroup, Default::default())
        .expect("subscribe");
    let notifier = everything.notify_to(|event| match event {
        es::Event::User(_) => Some((es::AckOrNack::Ack, Vec::new())),
        es::Event::System(e) if matches!(e.kind(), es::SystemKind::Ack | es::SystemKind::Nack) => {
            Some((es::AckOrNack::Ack, Vec::new()))
        }
        _ => None,
    });

    // Acks commit while the watcher may still be reading its history, so `caught-up` may come
    // before or after them. Poll with `pending_event`, which returns at once either way.
    async fn acked_ids(watcher: &mut es::Subscription, until: Uuid, acked: &mut Vec<String>) {
        let until = until.to_string();
        tokio::time::timeout(TIMEOUT, async {
            while acked.last() != Some(&until) {
                match watcher.pending_event() {
                    Some(event) => match event.expect("the connection is open") {
                        es::Event::System(ack) => {
                            assert_eq!(*ack.kind(), es::SystemKind::Ack);
                            acked.push(ack.links()[es::ACKED_LINK].clone());
                        }
                        es::Event::Meta(es::MetaEvent::CaughtUp) => {}
                        other => panic!("unexpected {other:?}"),
                    },
                    None => tokio::time::sleep(Duration::from_millis(10)).await,
                }
            }
        })
        .await
        .expect("the ack in time");
    }
    let mut acked = Vec::new();
    acked_ids(&mut watcher, event.id(), &mut acked).await;

    // The task handles events in log order, so an ack of the first ack would commit before the
    // ack of this marker.
    let marker = user_event("jobs", "marker");
    connection
        .send_events(group(), vec![marker.clone().into()])
        .await
        .expect("publish");
    acked_ids(&mut watcher, marker.id(), &mut acked).await;
    assert_eq!(acked, [event.id().to_string(), marker.id().to_string()]);
    drop(notifier);

    // The acks named the notifier's own consumer, whose position is now the marker's: resuming
    // it on `jobs` delivers neither event again.
    let mut resumed = connection
        .subscribe(group(), notified, "jobs", Default::default())
        .expect("subscribe");
    assert_eq!(
        next(&mut resumed).await,
        es::Event::Meta(es::MetaEvent::CaughtUp)
    );
}

#[tokio::test]
async fn publishing_an_event_again_reports_a_duplicate() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let connection = es::connect(&server.url).await.expect("connect");
    let event = user_event("again", "once");
    let first = connection
        .send_events(group(), vec![event.clone().into()])
        .await
        .expect("publish");
    let index = applied_index(&first, 0);

    let again = connection
        .send_events(group(), vec![event.into()])
        .await
        .expect("publish again");
    let es::Outcome::Duplicate {
        position: Some(position),
    } = &again.parts[0].outcome
    else {
        panic!("a duplicate: {again:?}");
    };
    assert_eq!(position.index, index);

    // A delivered event, published back unchanged, is a duplicate too.
    let mut again = connection
        .subscribe(group(), Uuid::now_v7(), "again", Default::default())
        .expect("subscribe");
    let es::Event::User(delivered) = next(&mut again).await else {
        panic!("a user event");
    };
    let forwarded = connection
        .send_events(group(), vec![delivered.into()])
        .await
        .expect("publish the delivered event");
    assert!(
        matches!(forwarded.parts[0].outcome, es::Outcome::Duplicate { .. }),
        "{forwarded:?}"
    );
}

#[tokio::test]
async fn a_projection_type_delivers_its_rows_which_cannot_be_acked() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let connection = es::connect(&server.url).await.expect("connect");

    declare_widgets(&connection).await;

    let entity = Uuid::now_v7();
    connection
        .send_events(
            group(),
            vec![es::project_event("widgets", entity, 1)
                .body(r#"{"n":1}"#)
                .build()
                .expect("a projection write")
                .into()],
        )
        .await
        .expect("write a row")
        .into_result()
        .expect("applied");

    let mut widgets = connection
        .subscribe_rows(group(), "widgets")
        .expect("subscribe");
    assert_eq!(
        next(&mut widgets).await,
        es::Event::Meta(es::MetaEvent::CurrentRows)
    );
    let es::Event::System(row) = next(&mut widgets).await else {
        panic!("a row");
    };
    assert_eq!(*row.kind(), es::SystemKind::ProjectionEntryUpserted);
    assert_eq!(row.id(), entity);
    assert_eq!(row.topic(), "widgets");
    assert_eq!(row.body(), br#"{"n":1}"#);
    assert_eq!(row.log_index(), None);
    assert_eq!(
        next(&mut widgets).await,
        es::Event::Meta(es::MetaEvent::CaughtUp)
    );
    assert_eq!(
        widgets.ack(&row, Vec::new()).await,
        Err(es::PublishError::NotInLog)
    );

    // An event from the log is no better: a subscription to rows has no consumer to name.
    let logged = user_event("orders", "logged");
    connection
        .send_events(group(), vec![logged.clone().into()])
        .await
        .expect("publish");
    let mut orders = connection
        .subscribe(group(), Uuid::now_v7(), "orders", Default::default())
        .expect("subscribe");
    let es::Event::User(logged) = next(&mut orders).await else {
        panic!("a user event");
    };
    assert_eq!(
        widgets.ack(&logged, Vec::new()).await,
        Err(es::PublishError::NoConsumer)
    );

    connection
        .send_events(
            group(),
            vec![
                es::delete_projection_entry("widgets", entity, 2, Uuid::now_v7())
                    .build()
                    .expect("a projection write")
                    .into(),
            ],
        )
        .await
        .expect("delete the row")
        .into_result()
        .expect("applied");
    let es::Event::System(deleted) = next(&mut widgets).await else {
        panic!("the delete");
    };
    assert_eq!(*deleted.kind(), es::SystemKind::ProjectionEntryDeleted);
    assert_eq!(deleted.id(), entity);
}

#[tokio::test]
async fn a_notifier_ends_ok_after_end_and_err_on_a_rejected_bundle() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let connection = es::connect(&server.url).await.expect("connect");
    declare_widgets(&connection).await;
    connection
        .send_events(group(), vec![user_event("jobs", "work").into()])
        .await
        .expect("publish");
    let one = || es::SubscribeOptions {
        length: Some(1),
        ..Default::default()
    };

    let quiet = connection
        .subscribe(group(), Uuid::now_v7(), "jobs", one())
        .expect("subscribe")
        .notify_to(|_| None);
    assert_eq!(
        tokio::time::timeout(TIMEOUT, quiet)
            .await
            .expect("ends in time"),
        Ok(())
    );

    // A user event on a projection type is rejected as the entry is applied, and the bundle is
    // atomic, so the ack is rejected with it.
    let rejecting = connection
        .subscribe(group(), Uuid::now_v7(), "jobs", one())
        .expect("subscribe")
        .notify_to(|event| match event {
            es::Event::User(_) => Some((
                es::AckOrNack::Ack,
                vec![user_event("widgets", "misplaced").into()],
            )),
            _ => None,
        });
    let ended = tokio::time::timeout(TIMEOUT, rejecting)
        .await
        .expect("ends in time");
    let Err(es::NotifyError::Publish(es::PublishError::Rejected(published))) = ended else {
        panic!("a rejected bundle: {ended:?}");
    };
    assert!(published.rejected().is_some());
}

#[tokio::test]
async fn a_notifier_publishes_only_the_follow_ons_of_a_projection_row() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let connection = es::connect(&server.url).await.expect("connect");
    declare_widgets(&connection).await;
    connection
        .send_events(
            group(),
            vec![es::project_event("widgets", Uuid::now_v7(), 1)
                .build()
                .expect("a projection write")
                .into()],
        )
        .await
        .expect("write a row")
        .into_result()
        .expect("applied");

    let mut derived = connection
        .subscribe(group(), Uuid::now_v7(), "derived", Default::default())
        .expect("subscribe");
    let notifier = connection
        .subscribe_rows(group(), "widgets")
        .expect("subscribe")
        .notify_to(|event| match event {
            es::Event::System(_) => Some((
                es::AckOrNack::Ack,
                vec![user_event("derived", "from-row").into()],
            )),
            _ => None,
        });

    // A row is not in a log, so there is nothing to ack, and the follow-on is published alone.
    let follow_on = loop {
        match next(&mut derived).await {
            es::Event::User(event) => break event,
            es::Event::Meta(_) => {}
            other => panic!("unexpected {other:?}"),
        }
    };
    assert_eq!(follow_on.kind().as_str(), "test.happened");
    assert_eq!(follow_on.body(), b"from-row");
    drop(notifier);
}

#[tokio::test]
async fn a_notifier_ends_with_the_error_that_ends_its_subscription() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    let connection = es::connect(&server.url).await.expect("connect");
    let (seen, mut seen_rx) = tokio::sync::mpsc::unbounded_channel();
    let notifier = connection
        .subscribe(
            Uuid::now_v7(),
            Uuid::now_v7(),
            es::Scope::WholeGroup,
            Default::default(),
        )
        .expect("subscribe")
        .notify_to(move |event| {
            let _ = seen.send(event.kind().to_string());
            None
        });
    let ended = tokio::time::timeout(TIMEOUT, notifier)
        .await
        .expect("ends in time");
    let Err(es::NotifyError::Subscription(error)) = ended else {
        panic!("the subscription's error: {ended:?}");
    };
    assert_eq!(error.code, es::ErrorCode::UnknownGroup);
    // The callback saw the error before the task ended with it.
    assert_eq!(
        seen_rx.try_recv().as_deref(),
        Ok(es::MetaKind::Error.as_str())
    );
}

/// Takes `connections` connections in turn, and redirects the `subscribe` on each, as a follower
/// does, to `location`, or back to itself when that is `None`. It answers nothing else, so what
/// the client does afterwards has to go to where it was sent.
async fn redirecting_member(location: Option<String>, connections: u32) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let url = format!("http://{}", listener.local_addr().expect("local addr"));
    let location = location.unwrap_or_else(|| format!("{url}/ws/v1"));
    tokio::spawn(async move {
        for _ in 0..connections {
            let (stream, _) = listener.accept().await.expect("accept");
            let location = location.clone();
            tokio::spawn(redirect_subscribe(stream, location));
        }
    });
    url
}

async fn redirect_subscribe(stream: tokio::net::TcpStream, location: String) {
    let mut socket = tokio_tungstenite::accept_async(stream)
        .await
        .expect("handshake");
    let Some(Ok(Message::Binary(bytes))) = socket.next().await else {
        panic!("a subscribe document");
    };
    let subscribe = Document::parse(&bytes).expect("a document");
    assert_eq!(
        subscribe.headers.get("es-read-mode"),
        Some("linear-redirect")
    );
    let mut meta = es::Headers::new();
    meta.push("es-meta-op", "redirect");
    let sub = subscribe.headers.get("es-meta-sub").expect("a sub id");
    meta.push("es-meta-sub", sub.to_string());
    meta.push("location", location);
    let mut redirect = Vec::new();
    write_document(&mut redirect, &es::Headers::new(), &meta, &[]);
    socket
        .send(Message::Binary(redirect))
        .await
        .expect("send redirect");
    // Kept open, and read, so that the client's connection is not lost.
    while socket.next().await.is_some() {}
}

fn linear_redirect() -> es::SubscribeOptions {
    es::SubscribeOptions {
        read: es::ReadOptions {
            mode: es::ReadMode::LinearRedirect,
            ..Default::default()
        },
        ..Default::default()
    }
}

/// Subscribes at `url`, and returns why the stream failed, after checking that it then ends.
async fn redirect_failure(url: &str) -> String {
    let connection = es::connect(url).await.expect("connect");
    let mut subscription = connection
        .subscribe(group(), Uuid::now_v7(), "moved", linear_redirect())
        .expect("subscribe");
    let delivery = tokio::time::timeout(TIMEOUT, subscription.next())
        .await
        .expect("a delivery in time");
    let Some(Err(es::ConnectionError::Failed(why))) = delivery else {
        panic!("a failure: {delivery:?}");
    };
    let after = tokio::time::timeout(TIMEOUT, subscription.next())
        .await
        .expect("the stream ends in time");
    assert!(after.is_none(), "{after:?}");
    why
}

#[tokio::test]
async fn a_redirect_to_a_member_that_cannot_be_reached_ends_the_stream() {
    // Takes the connection and closes it, so the handshake fails.
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let location = format!("ws://{}/ws/v1", listener.local_addr().expect("local addr"));
    tokio::spawn(async move { while listener.accept().await.is_ok() {} });
    let follower = redirecting_member(Some(location.clone()), 1).await;

    let why = redirect_failure(&follower).await;
    assert!(
        why.starts_with(&format!("following a redirect to {location} failed: ")),
        "{why}"
    );
}

#[tokio::test]
async fn a_member_that_redirects_to_itself_is_given_up_on() {
    // The first connection, and one for each of the five redirects that are followed.
    let follower = redirecting_member(None, 6).await;

    let why = redirect_failure(&follower).await;
    assert!(
        why.ends_with("5 redirects in a row delivered nothing"),
        "{why}"
    );
}

#[tokio::test]
async fn a_redirected_subscription_is_followed_and_acks_where_it_landed() {
    let dir = tempfile::tempdir().expect("tempdir");
    let server = serve(dir.path()).await;
    es::connect(&server.url)
        .await
        .expect("connect")
        .send_events(group(), vec![user_event("moved", "a").into()])
        .await
        .expect("publish");
    let follower = redirecting_member(Some(format!("{}/ws/v1", server.url)), 1).await;

    let connection = es::connect(&follower).await.expect("connect");
    let mut subscription = connection
        .subscribe(group(), Uuid::now_v7(), "moved", linear_redirect())
        .expect("subscribe");
    let es::Event::User(event) = next(&mut subscription).await else {
        panic!("a user event");
    };
    assert_eq!(event.body(), b"a");
    tokio::time::timeout(TIMEOUT, subscription.ack(&event, Vec::new()))
        .await
        .expect("the ack is answered by the member that serves the subscription")
        .expect("ack");
}
