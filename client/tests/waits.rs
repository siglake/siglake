//! No request waits without end unless it is told to, and one that is given
//! up for its time closes its connection.

mod common;

use std::time::{Duration, Instant};

use common::*;
use siglake_client::ask::{self, Form, Rows};
use siglake_client::failure::Kind;
use siglake_client::out::Sink;

const NDJSON: &str = "application/x-ndjson";
const SHORT: Duration = Duration::from_millis(300);
const SOON: Duration = Duration::from_secs(3);

#[test]
fn a_peer_that_says_nothing_is_given_up_and_sees_its_connection_closed() {
    run(async {
        // Unless told, as long as a reader lets a question run and a little.
        let fake = Fake::start(vec![silent()]).await;
        assert_eq!(fake.client(None).wait(), Some(Duration::from_secs(305)));

        // It takes the request and says nothing.
        let client = fake.client(None).waiting(Some(SHORT));
        let began = Instant::now();
        let failure = ask::tables(&client, 0).await.unwrap_err();
        assert_eq!((failure.kind, failure.kind.code()), (Kind::Time, 7), "{failure:?}");
        assert!(failure.message.contains("no reply from") && failure.message.contains("within 300ms"), "{failure:?}");
        assert!(began.elapsed() >= SHORT && began.elapsed() < SOON, "{:?}", began.elapsed());
        assert!(fake.closed_within(1, SOON).await, "the reader sees the connection close");

        // It begins an answer and says no more.
        let fake = Fake::start(vec![holding(cut_short(NDJSON, &["{\"columns\":[\"a\"]}\n{\"rows\":[{\"a\":1}]}\n"]))]).await;
        let client = fake.client(None).waiting(Some(SHORT));
        let mut rows = Rows::open(&client, &asked(None), 0).await.ok().unwrap();
        assert_eq!(rows.next().await.unwrap().unwrap().len(), 1);
        let failure = rows.next().await.unwrap_err();
        assert_eq!(failure.kind, Kind::Time, "{failure:?}");
        assert!(failure.message.contains("nothing more of it arrived within 300ms"), "{failure:?}");
        assert!(fake.closed_within(1, SOON).await, "closed when it was given up, though the rows are still in hand");
        drop(rows);

        // The same passed through to a file: its time is said, and no file is left.
        let fake = Fake::start(vec![holding(cut_short("text/csv", &["a,b\n1,2\n"]))]).await;
        let path = scratch("silent.csv");
        let mut sink = Sink::file(&path).unwrap();
        let failure = ask::pass(&fake.client(None).waiting(Some(SHORT)), &asked(None), Form::Csv, 0, &mut sink).await.unwrap_err();
        assert_eq!(failure.kind, Kind::Time, "{failure:?}");
        assert!(failure.hint.is_none(), "it is not taken for a reply that ended short: {failure:?}");
        drop(sink);
        assert!(!path.exists());
        assert!(fake.closed_within(1, SOON).await);

        // Told to wait without end it does, for as long as this test looks;
        // and when its asker goes, so does its connection.
        let fake = Fake::start(vec![silent()]).await;
        let client = fake.client(None).waiting(None);
        assert!(tokio::time::timeout(Duration::from_millis(900), ask::tables(&client, 0)).await.is_err());
        assert!(fake.closed_within(1, SOON).await);
    });
}
