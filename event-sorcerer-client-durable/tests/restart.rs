//! Restart survival of the durable apprentice. The upstream is a WebSocket server that reads
//! every frame and never answers, so a publish stays unanswered, and the test reads what the
//! apprentice sent.

use std::sync::Arc;
use std::time::Duration;

use es::Journal as _;
use event_sorcerer_client_durable::open_apprentice;
use event_sorcerer_client_durable::TursoJournal;
use event_sorcerer_client_sdk as es;
use futures::StreamExt;
use tokio::net::TcpListener;
use tokio::sync::mpsc;

const TIMEOUT: Duration = Duration::from_secs(10);

/// Accepts WebSocket connections and forwards every frame to the returned queue.
async fn silent_server() -> (String, mpsc::UnboundedReceiver<Vec<u8>>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let url = format!("ws://{}", listener.local_addr().expect("address"));
    let (frames, received) = mpsc::unbounded_channel();
    tokio::spawn(async move {
        loop {
            let Ok((stream, _)) = listener.accept().await else {
                return;
            };
            let frames = frames.clone();
            tokio::spawn(async move {
                let Ok(mut socket) = tokio_tungstenite::accept_async(stream).await else {
                    return;
                };
                while let Some(Ok(message)) = socket.next().await {
                    let _ = frames.send(message.into_data());
                }
            });
        }
    });
    (url, received)
}

fn group() -> es::GroupId {
    uuid::Uuid::now_v7()
}

fn built(topic: &str) -> es::UserEvent {
    es::event(es::UserKind::new("k").expect("a user kind"), topic)
        .ttl(None)
        .build()
        .expect("a built event")
}

/// The next frame that the server received, as text.
async fn next_frame(received: &mut mpsc::UnboundedReceiver<Vec<u8>>) -> String {
    let frame = tokio::time::timeout(TIMEOUT, received.recv())
        .await
        .expect("a frame in time")
        .expect("the server is running");
    String::from_utf8_lossy(&frame).into_owned()
}

/// Sends one event, and gives up on it once the server has it, as a crash would.
async fn send_unanswered(
    apprentice: &es::Apprentice,
    received: &mut mpsc::UnboundedReceiver<Vec<u8>>,
    to: es::GroupId,
    event: es::UserEvent,
) -> String {
    let apprentice = apprentice.clone();
    let sending = tokio::spawn(async move { apprentice.send_events(to, vec![event.into()]).await });
    let frame = next_frame(received).await;
    sending.abort();
    let _ = sending.await;
    frame
}

/// Waits until `journal` is the only owner, which means that its writer task is done, and then
/// closes it. A restart must not have the old database open.
async fn close(mut journal: Arc<TursoJournal>) {
    tokio::time::timeout(TIMEOUT, async {
        loop {
            match Arc::try_unwrap(journal) {
                Ok(journal) => return drop(journal),
                Err(shared) => {
                    journal = shared;
                    tokio::time::sleep(Duration::from_millis(10)).await;
                }
            }
        }
    })
    .await
    .expect("the journal is released");
}

/// Opens the journal under `root` and makes an apprentice from it.
async fn start(
    connection: &es::Connection,
    root: &std::path::Path,
    target_bound: usize,
) -> (es::Apprentice, Arc<TursoJournal>) {
    let journal = Arc::new(TursoJournal::open(root).expect("opened"));
    let apprentice = connection
        .apprentice_with_journal(target_bound, journal.clone())
        .await
        .expect("made");
    (apprentice, journal)
}

/// Ends a run: writes what is queued, drops the apprentice, and closes the journal.
async fn stop(apprentice: es::Apprentice, journal: Arc<TursoJournal>) {
    apprentice.flush_journal().await;
    drop(apprentice);
    close(journal).await;
}

#[tokio::test]
async fn unanswered_events_survive_a_restart_and_are_sent_again_by_drain() {
    let root = tempfile::tempdir().expect("tempdir");
    let (url, mut received) = silent_server().await;
    let to = group();

    let connection = es::connect(&url).await.expect("connected");
    let (first, journal) = start(&connection, root.path(), 8).await;
    let event = built("orders");
    let id = event.id();
    send_unanswered(&first, &mut received, to, event).await;
    stop(first, journal).await;
    drop(connection);

    let connection = es::connect(&url).await.expect("connected again");
    let (second, _journal) = start(&connection, root.path(), 8).await;
    let draining = {
        let second = second.clone();
        tokio::spawn(async move { second.drain().await })
    };
    let frame = next_frame(&mut received).await;
    assert!(
        frame.contains(&id.to_string()),
        "drain sent the event that the first run left unanswered: {frame}"
    );
    assert!(frame.contains(&to.to_string()), "to its group: {frame}");
    draining.abort();
}

#[tokio::test]
async fn the_position_counter_continues_after_a_restart() {
    let root = tempfile::tempdir().expect("tempdir");
    let (url, mut received) = silent_server().await;
    let to = group();

    let connection = es::connect(&url).await.expect("connected");
    let (first, journal) = start(&connection, root.path(), 8).await;
    send_unanswered(&first, &mut received, to, built("a")).await;
    send_unanswered(&first, &mut received, to, built("b")).await;
    stop(first, journal).await;

    let (second, _journal) = start(&connection, root.path(), 8).await;
    send_unanswered(&second, &mut received, to, built("c")).await;

    let mut cursor = second.local_cursor();
    let mut counters = Vec::new();
    let mut indexes = Vec::new();
    while let Some(item) = cursor.pending() {
        if let es::LocalItem::Event { counter, event } = item {
            counters.push(counter);
            let es::Publishable::User(event) = event else {
                panic!("a user event");
            };
            indexes.push(event.positions().expect("positions")[0].index);
        }
    }
    assert_eq!(counters, vec![0, 1, 2], "no counter is used twice");
    assert_eq!(indexes, vec![0, 1, 2], "the positions follow the counters");
}

#[tokio::test]
async fn the_group_id_and_target_bound_are_restored() {
    let root = tempfile::tempdir().expect("tempdir");
    let (url, _received) = silent_server().await;
    let connection = es::connect(&url).await.expect("connected");

    let (first, journal) = start(&connection, root.path(), 5).await;
    first.set_target_bound(7);
    let group = first.group_id();
    stop(first, journal).await;

    // The bound that the caller passes does not override the one that the journal holds.
    let (second, _journal) = start(&connection, root.path(), 99).await;
    assert_eq!(second.group_id(), group);
    assert_eq!(second.target_bound(), 7);
}

#[tokio::test]
async fn a_different_root_has_its_own_group_id() {
    let (url, _received) = silent_server().await;
    let connection = es::connect(&url).await.expect("connected");
    let (one, two) = (
        tempfile::tempdir().expect("tempdir"),
        tempfile::tempdir().expect("tempdir"),
    );
    let first = open_apprentice(&connection, one.path(), 5)
        .await
        .expect("one");
    let second = open_apprentice(&connection, two.path(), 5)
        .await
        .expect("two");
    assert_ne!(first.group_id(), second.group_id());
}

#[tokio::test]
async fn every_kind_of_record_round_trips_through_a_reopen() {
    let root = tempfile::tempdir().expect("tempdir");
    let journal = Arc::new(TursoJournal::open(root.path()).expect("opened"));
    let to = group();
    let entry = |counter: u64, topic: &str| es::JournalEntry {
        counter,
        group: to,
        bundle: 0,
        event: built(topic).into(),
        unreadable: 0,
    };
    let kept = entry(1, "kept");
    let subscription = es::JournalSubscription {
        group: to,
        consumer: uuid::Uuid::now_v7(),
        scope: es::Scope::Topic("orders".to_string()),
        options: es::SubscribeOptions {
            since: Some(es::Since {
                index: 4,
                part: Some(2),
            }),
            until: Some(es::Until::Index(9)),
            length: Some(3),
        },
    };
    let whole = es::JournalSubscription {
        scope: es::Scope::WholeGroup,
        options: es::SubscribeOptions::default(),
        ..subscription.clone()
    };

    for record in [
        es::JournalRecord::Published {
            next_counter: 3,
            entries: vec![entry(0, "released"), kept.clone(), entry(2, "later")],
        },
        es::JournalRecord::Released {
            counters: vec![0, 2],
        },
        es::JournalRecord::Unreadable {
            counter: 1,
            count: 2,
        },
        es::JournalRecord::Subscribed(subscription.clone()),
        es::JournalRecord::Subscribed(subscription.clone()),
        es::JournalRecord::Subscribed(whole.clone()),
    ] {
        journal.append(record).await.expect("appended");
    }
    close(journal).await;

    let reopened = TursoJournal::open(root.path()).expect("reopened");
    let state = reopened.load().await.expect("loaded");
    assert_eq!(state.next_counter, 3);
    assert_eq!(
        state.unanswered,
        vec![es::JournalEntry {
            unreadable: 2,
            ..kept
        }]
    );
    assert_eq!(state.subscriptions.len(), 2, "a repeat is recorded once");
    assert!(state.subscriptions.contains(&subscription));
    assert!(state.subscriptions.contains(&whole));
}
