//! A reader asks the other readers of its deployment for the parts of a
//! question, and puts what they give with its own part.
//!
//! A reader that was told which readers are its peers ([`Asks`]) answers a
//! question in parts where the question gains by it: one that
//! [`crate::shared::alone`] does not leave to one reader, of one table,
//! forecast to read as much as the reader's floor or more
//! ([`crate::provider::LogsTable::forecast`]), that is not long to plan
//! ([`PLANNED_BY_EACH`]), that is not a count which the dictionaries of
//! fewer indexes tell than one reader asks at once
//! ([`Asks::counting_from`]), and that the table's list does not answer by
//! itself ([`crate::shared::answered_whole`]). What is told of a question
//! is said of answering it ([`Decided`]). What follows is
//! [`crate::Engine`]'s, where a question's plan is made:
//!
//! - Every peer at hand is asked for a part at once, before the reader
//!   plans its own, which is part 0: a question that its indexes answer is
//!   all planning, and asked after, the peers would begin when the asked
//!   reader had done. Each is told the instant the question was asked and
//!   the version the reader holds of the table, with the digest of its
//!   list ([`crate::shared::Sent`]), and which workspaces the question's
//!   asker may read, whose token this reader held it to and sends to
//!   nobody. Before it is told any of that, a peer has shown that it is a
//!   reader of this one's deployment, and what is said then is sealed for
//!   it, as its reply is for this reader ([`crate::door`]).
//! - A peer's reply begins when its part is planned ([`Coming::begun`]):
//!   the part's columns, the terms it was planned on and the words of its
//!   cut. The reader waits for every reply to begin, and holds each to its
//!   own part's terms and cut ([`crate::shared::Gathering`]), before there
//!   is a plan of the answer. So nothing of an answer is worked out, or
//!   sent, of parts that are not parts of one plan.
//! - A part that does not come so is run by this reader in the peer's
//!   place, at the same version: one refused (the peer is of another
//!   build, no longer has the version, is busy, was not told that it has
//!   peers), one whose peer was not reached, one planned on other terms
//!   or cut elsewhere. The question is not answered alone for it, and
//!   does not fail for it. The peer is left out of the questions of the
//!   next seconds ([`LEFT_OUT`]), unless what stood in the way is the
//!   question's own and no lack of the peer's ([`NoPart`]).
//! - In the plan of the answer a peer's part is a [`PartExec`]: the rows of
//!   its reply as they come. One that is lost before any of its rows was
//!   handed on is run here as well. One that is lost after is the
//!   question's failure ([`Lost`]): what was worked out of its rows cannot
//!   be taken back. Such a question is asked again of this reader alone,
//!   once, where nothing of its answer was given to its asker.
//! - A part's reply ends with what answering the part took, as a reader
//!   says of any question. What its plan left its scans to read and what
//!   it read of the store are added to this reader's own, so what is said
//!   of answering the question is the sum of its parts ([`Divided`]). A
//!   sort that keeps a few rows is done with a part when it has the rows
//!   it wants of it, before it asks for the part's end: a batch of such a
//!   part is handed on once what follows it has come, so a part of one
//!   batch has said what it took by then.
//!
//! - This reader says when the question's time is over, and lets go of
//!   every part then. A part is told the time its question has left and a
//!   little more ([`crate::shared::PART_OVER`]): its own time is for a
//!   reader that asked and is gone without a word.
//!
//! A reader's peers are the readers at the addresses it was started with
//! ([`Asks::named`]), or the readers that a name answers
//! ([`Asks::by_name`]): then the name is looked up every few seconds
//! ([`LOOKED_UP_EVERY`]), and each address it answers is asked which
//! reader it is before it is asked for a part ([`Asks::looked_up`]). A
//! reader that comes up is asked from the lookup that first answers it,
//! and one the name no longer answers is asked no more: a set of readers
//! that grows and shrinks is asked as it is.
//!
//! What the readers of a deployment hold of one another's questions is held
//! to the rules of any question's. A question past what its reader plans
//! is refused before a peer is asked, and one that is long to plan is asked
//! of nobody ([`PLANNED_BY_EACH`]). A part is a question where it is
//! answered: planned within that reader's bound, counted, refused and
//! given up as any other. What has come of the replies is counted to the
//! question that asked ([`Read`]). Where it may hold no more for them, or a
//! step that puts them together is refused what it was to make, that is no
//! answer yet: the question is asked again of this reader alone
//! ([`asked_again`]), and refused where that is refused.
//!
//! A peer that works says so. An aggregate's part has nothing to send until
//! it is done, so its reply says every half second that its reader is there
//! ([`crate::forms::PART_THERE`]). A peer of which nothing comes for some
//! seconds ([`SILENT`]), no piece of its reply that is whole and is its own,
//! is gone without a word, or stands still, or is kept from being heard:
//! its part is lost, and is run here as any other that is, and the peer is
//! asked for no other until it has said again, asked aside from any
//! question, that it is there ([`Asks::asks_after`]).
//!
//! What a reader does not do: ask a part a second time of another peer, or
//! of the same; or tell a peer that works slowly from one that works fast.
//! Of a part whose reader says that it is there the question's own time is
//! the only limit.

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use arrow::array::RecordBatch;
use arrow::buffer::Buffer;
use arrow::datatypes::SchemaRef;
use arrow::ipc::reader::StreamDecoder;
use datafusion::common::tree_node::TreeNodeRecursion;
use datafusion::common::utils::memory::get_record_batch_memory_size;
use datafusion::error::{DataFusionError, Result};
use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool, MemoryReservation};
use datafusion::execution::{SendableRecordBatchStream, TaskContext};
use datafusion::physical_expr::{EquivalenceProperties, LexOrdering, PhysicalExpr};
use datafusion::physical_plan::execution_plan::{Boundedness, EmissionType};
use datafusion::physical_plan::stream::RecordBatchStreamAdapter;
use datafusion::physical_plan::{DisplayAs, DisplayFormatType, ExecutionPlan, Partitioning, PlanProperties};
use hyper::header::{HeaderName, HeaderValue};
use serde_json::{json, Value};
use siglake_client::config::Resolved;
use siglake_client::http::{Client, Reply, Target};

use crate::door::{Door, Opens, Shown};
use crate::forms::{PART_ENDED, PART_ROWS, PART_THERE};
use crate::shared::{At, Kind, Peers, Sent, CUT, MOST_PARTS, PART_OVER, PEER, SEALED, TAKES_PARTS, TERMS, WHO};

/// How long a peer that gave no part of a question is left out of the
/// questions that follow: asked again then, it is found to answer or not.
pub const LEFT_OUT: Duration = Duration::from_secs(5);

/// The bytes a question is forecast to read from which it is asked in
/// parts, unless the reader is told: below it a question is one reader's,
/// and costs no asking.
pub const FLOOR: u64 = 1 << 30;

/// The most a question that is asked in parts may take to plan, in the
/// seconds a reader reckons it by (`--max-planning-seconds`,
/// [`crate::chains::Room`]): every reader makes a plan of the whole question
/// for its part. A longer one is the asked reader's own. It gains little by
/// parts, and what its plan holds is counted by nothing: questions pass the
/// bound a reader has unless it is told that take all the memory of one of
/// 8 GiB, and asked in parts such a question would end every reader of the
/// deployment where it ends one.
///
/// Measured with three readers of 8 GiB and a table of 125 million rows: of
/// seven kinds of chained expressions, each under four kinds of question, the
/// longest that is still asked in parts, and the most that any of the three
/// readers held, the rows they read with it.
///
/// | at | the most held |
/// |---|---|
/// | 0.05 | 0.6 GiB |
/// | **0.1** | **0.9 GiB** |
/// | 0.25 | 2.1 GiB |
/// | 0.5 | 2.9 GiB |
/// | 1 | 8.0 GiB, and one refused for memory (507) |
///
/// Of 256 questions as people ask them of logs none is over it: 191 of them
/// are asked in parts at 0.1 as at 1. Of 98 that were made to be large (a key
/// of 40 columns put together, 500 `not like`s) 20 are asked in parts and
/// not 32. All of this was measured before long chains of `and` and `or`
/// came to be planned in halves (`chains::read`), and not since: 500 and
/// 1,500 `not like`s are asked in parts now, and 1,990 are not.
pub(crate) const PLANNED_BY_EACH: f64 = 0.1;

/// How long a connection to a peer is waited for. Peers are a deployment's
/// own readers, a network's hop away: one that is not reached in this is
/// away, and its part is run by the reader that asked.
const CONNECT_WITHIN: Duration = Duration::from_secs(1);

/// How long a peer that was asked for a part may give nothing of it, not
/// even that it is there, unless the reader is told: six times what a peer
/// lets pass before it says so.
pub const SILENT: Duration = Duration::from_secs(3);

/// The log is told no more often than this why one peer gives no part, for
/// each kind of reason.
const SAID_EVERY: Duration = Duration::from_secs(60);

/// How often the name of a reader's peers is looked up
/// ([`Asks::by_name`]): a reader that comes up is asked for parts within
/// this of the name answering its address, and one that the name no longer
/// answers is asked for none within it.
pub const LOOKED_UP_EVERY: Duration = Duration::from_secs(5);

/// How long a lookup of the name is waited for. One that has not answered
/// in this has failed, as one that was answered with an error has.
const LOOKUP_WITHIN: Duration = Duration::from_secs(2);

/// How long the peers of the name's last answer are kept while its lookups
/// fail: a name that is not answered for a moment says nothing of the
/// readers behind it, which answer parts as they did, and one that has
/// gone meanwhile is found gone by the part it does not give. Past this
/// the reader asks nobody, until the name is answered again.
pub const KEPT: Duration = Duration::from_secs(30);

/// How long an address is waited for to say which reader it is, from the
/// connection to it to the last of what it says.
const SAID_WITHIN: Duration = Duration::from_secs(2);

/// How many addresses are asked at once which readers they are.
const ASKED_AT_ONCE: usize = 64;

/// The bytes before a frame's own: its kind, and how many they are.
const FRAME_HEAD: usize = 9;

/// The most bytes a frame of a part's reply says it has. A reader writes a
/// frame for the columns, one for each batch of rows and one for the end
/// ([`crate::forms::Written`]), so a frame is a batch at the most; one that
/// says more is not a frame, and is not waited for.
const MOST_OF_A_FRAME: u64 = 1 << 30;

/// The most that is read of a reply that is no part, for its words.
const MOST_SAID: usize = 2048;

/// What is said when a lock of this module is found poisoned: nothing
/// that holds one can panic.
const HELD: &str = "what is kept of a peer";

/// The readers a reader asks for the parts of its questions, and what it
/// asks them with.
pub struct Asks {
    /// The peers as a question finds them: the readers at the addresses
    /// this reader was started with, or those the last lookup of their
    /// name left ([`Asks::looked_up`]).
    peers: Mutex<Vec<Arc<Peer>>>,
    /// What it shows its peers with, and holds them to.
    door: Arc<Door>,
    /// This reader's own id: what says it is no peer.
    id: String,
    /// A question forecast to read fewer bytes than this is one reader's.
    floor: u64,
    /// A count that the dictionaries of fewer indexes than this tell is one
    /// reader's ([`Asks::counting_from`]). 0: no count is for that.
    counting_from: usize,
    /// How long a peer that gave no part is left out.
    left_out: Duration,
    /// How long a peer may give nothing of a part before the part is lost
    /// ([`SILENT`]). `None`: as long as the question may take.
    silent: Option<Duration>,
    /// The name the peers are looked up by, where they are.
    named: Option<Named>,
    /// What it has asked of them since it started.
    counts: Counts,
}

/// What a reader has asked of its peers since it started, as `/metrics`
/// says it ([`Asks::asked`]).
#[derive(Default)]
struct Counts {
    /// The questions it asked in parts.
    questions: AtomicU64,
    /// The parts of those that it asked of peers: all but its own.
    parts: AtomicU64,
    /// Those of them it ran in the peer's place.
    here: AtomicU64,
    /// And those that were lost when rows of theirs had been handed on,
    /// or that it could not run in the peer's place: each the failure of
    /// its question as it was asked in parts ([`Lost`]).
    lost: AtomicU64,
    /// The parts that peers did not give, or not all of, by what each
    /// lacked: in the order of [`Lacks::ALL`].
    not_given: [AtomicU64; Lacks::ALL.len()],
}

impl fmt::Debug for Asks {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let said: Vec<String> = self.peers.lock().expect(HELD).iter().map(|peer| peer.said.clone()).collect();
        write!(f, "Asks({said:?}, a secret, from {} bytes)", self.floor)
    }
}

/// One of them.
pub(crate) struct Peer {
    /// Its address, as this reader was told it or as its name answered it.
    said: String,
    /// The id it said when it was asked which reader it is. Empty for a
    /// reader whose address this one was started with: that one is taken
    /// to be the peer its operator named.
    id: String,
    client: Client,
    /// The instant it is left out until, when it is.
    out: Mutex<Option<Instant>>,
    /// It gave no part, and has not said since which reader it is: what
    /// answers at its address may be another reader by now, or none.
    doubted: AtomicBool,
    /// It is being asked, aside from any question, whether it is there
    /// ([`Asks::asks_after`]).
    asked_after: AtomicBool,
    /// When the log was last told of what it lacks, for each kind.
    told: Mutex<[Option<Instant>; Lacks::ALL.len()]>,
}

impl Peer {
    fn new(said: String, id: String, client: Client) -> Arc<Peer> {
        // How long a part's reply is waited for is this module's to say and
        // not the client's.
        Arc::new(Peer { said, id, client: client.waiting(None), out: Mutex::new(None), doubted: AtomicBool::new(false), asked_after: AtomicBool::new(false), told: Mutex::default() })
    }

    fn at_hand(&self, now: Instant) -> bool {
        let out = *self.out.lock().expect(HELD);
        !self.doubted.load(Relaxed) && out.is_none_or(|until| now >= until)
    }

    /// Whether the log is told now what this peer `lacks`, which it was not
    /// for a while ([`SAID_EVERY`]).
    fn is_told_of(&self, lacks: Lacks, now: Instant) -> bool {
        let mut told = self.told.lock().expect(HELD);
        let last = &mut told[lacks as usize];
        if last.is_some_and(|last| now.duration_since(last) < SAID_EVERY) {
            return false;
        }
        *last = Some(now);
        true
    }
}

/// What a name answers when it is looked up: the addresses of the readers
/// behind it, each as `address:port`. A test's is a function of its own.
pub(crate) type Lookup = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = std::io::Result<Vec<String>>> + Send>> + Send + Sync>;

/// How the reader at an address that the name answered is reached.
pub(crate) type Reach = Arc<dyn Fn(&str) -> anyhow::Result<Client> + Send + Sync>;

/// The name a reader's peers are looked up by, and what is known of the
/// addresses it answered last.
struct Named {
    /// The name, as the reader was told it.
    said: String,
    lookup: Lookup,
    reach: Reach,
    /// Held through a lookup and what follows from it: one at a time.
    looked: tokio::sync::Mutex<Looked>,
    /// The lookups that gave no answer.
    failed: AtomicU64,
}

/// What the lookups of a name have left.
#[derive(Default)]
struct Looked {
    /// What each address of the name's last answer is.
    known: BTreeMap<String, Is>,
    /// When the name last answered.
    answered: Option<tokio::time::Instant>,
    /// Whether its last lookup failed.
    failing: bool,
    /// The addresses that are asked for no part and why, as last said in a
    /// line of the log.
    not_asked: String,
}

/// What an address that the name answers is.
enum Is {
    /// This reader: the address said this reader's own id.
    Itself,
    /// A reader that is asked for parts.
    Peer(Arc<Peer>),
    /// None that is asked for parts, as things are: it is asked again
    /// which reader it is at each lookup.
    No(Not),
}

/// Why an address is asked for no part.
#[derive(Debug, Clone, PartialEq)]
enum Not {
    /// It was not reached, or did not say which reader it is in time.
    Away,
    /// It is a reader that is not ready to answer yet.
    NotReady,
    /// It has a clock of another time than this reader's, or was asked by
    /// somebody before with what this reader asked it with.
    Over,
    /// It is a reader of another build, which would refuse every part.
    Build(String),
    /// What answers there does not say which reader it is: its status.
    NoPeer(u16),
    /// What answers there says that it is a reader, and does not show that
    /// it has the deployment's secret.
    NotShown,
}

/// Why a reader has not shown which reader it is.
enum NotMet {
    /// Nothing of a reply came, or not all of it.
    Failed(siglake_client::failure::Failure),
    /// It did not say: its status, and its words.
    Said(u16, Vec<u8>),
    /// What it said does not show that it has the deployment's secret.
    NotShown,
}

impl fmt::Display for Not {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Not::Away => f.write_str("not reached"),
            Not::NotReady => f.write_str("not ready"),
            Not::Over => f.write_str("its clock and this reader's are not of one time, or somebody asked it first with what this reader sent"),
            Not::Build(build) => write!(f, "of the build [{build}]"),
            Not::NoPeer(status) => write!(f, "no reader of this deployment answers there: {status}"),
            Not::NotShown => f.write_str("what answers there does not show that it has this deployment's secret"),
        }
    }
}

/// What an address said when it was asked which reader it is.
enum Said {
    Itself,
    Peer { id: String, client: Client },
    No(Not),
}

impl Asks {
    /// Of the readers at the addresses `named` (`http://host:port`, or
    /// `https://`), which are the other readers of this one's deployment
    /// and not itself, asked with the secret `peers` holds. `floor` is the
    /// bytes a question is forecast to read from which it is asked in
    /// parts. An address that is none is refused in words that say which.
    pub fn named(named: &[String], peers: &Peers, floor: u64) -> anyhow::Result<Asks> {
        let mut clients = Vec::new();
        for address in named {
            let resolved = Resolved { endpoint: address.clone(), token: None, ca_file: None, said_by: "what the reader was started with (--peers)".into(), token_withheld: None, connect_timeout: CONNECT_WITHIN };
            let client = Client::new(&resolved).map_err(|failure| anyhow::anyhow!("a peer's address: {}", failure.message))?;
            clients.push((client.target.url(), client));
        }
        anyhow::ensure!(!clients.is_empty(), "no peer is named");
        // With this reader's own, a part each.
        anyhow::ensure!(clients.len() < MOST_PARTS, "{} peers are named, and a question is of {MOST_PARTS} parts at the most, the asked reader's own among them", clients.len());
        Ok(Asks::of(clients, peers, floor, LEFT_OUT).silent_for(Some(SILENT)))
    }

    /// The same, of peers that may give nothing of a part for as long as
    /// `silent` before the part is lost; `None`: for as long as the question
    /// may take.
    pub fn silent_for(self, silent: Option<Duration>) -> Asks {
        Asks { silent, ..self }
    }

    /// The same, of a reader that asks its peers for the parts of a count
    /// which the dictionaries of the files' indexes alone tell where it has
    /// `indexes` of them to ask or more, and answers one that has fewer by
    /// itself. 0, as it is where nothing is said: however many it has.
    ///
    /// Such a count reads no row and no list of rows: it is a request to
    /// each file's index, or none where the reader holds its number, and next
    /// to no work besides ([`crate::provider::Forecast::indexes`]). A reader
    /// has so many of these requests under way at once (`--lookups`). Up to
    /// that many are all sent together, and a count that is asked again gains
    /// nothing by several readers, each of which has to be asked, to plan the
    /// question and to answer first. Of more, some wait in the asked
    /// reader's line for others to come back: that wait is what the peers
    /// take away, and so the number is the reader's own lookups at once,
    /// unless it is told.
    ///
    /// That is told from how the requests are sent, and it is not the best
    /// number for every use: a count asked for the first time was sooner in
    /// parts of fewer files than that, and one asked again later in parts of
    /// more, where the readers hold the numbers. What was measured, eight
    /// readers beside one of the same tables, is in `docs/running.md`, "Which
    /// questions".
    pub fn counting_from(self, indexes: usize) -> Asks {
        Asks { counting_from: indexes, ..self }
    }

    /// Of `clients`, each with what it is called: readers reached however
    /// the client reaches them, which for a test is in its own process.
    pub(crate) fn of(clients: Vec<(String, Client)>, peers: &Peers, floor: u64, left_out: Duration) -> Asks {
        let peers_of = clients.into_iter().map(|(said, client)| Peer::new(said, String::new(), client)).collect();
        Asks { peers: Mutex::new(peers_of), door: peers.door().clone(), id: peers.id().to_string(), floor, counting_from: 0, left_out, silent: None, named: None, counts: Counts::default() }
    }

    /// Of the readers that `name` answers (`http://name:port`), looked up
    /// from when [`Asks::looks_up`] is called, and asked with the secret
    /// `peers` holds. Until the first lookup has answered and the readers
    /// behind it have said which they are, the reader asks nobody.
    ///
    /// The name is looked up as the machine looks any name up, and every
    /// address it answers is taken, of either family. Each is reached as
    /// it is, by `http`: a certificate is for a name and not for the
    /// addresses behind it, so `https` is refused here in words that say
    /// what to do instead.
    pub fn by_name(name: &str, peers: &Peers, floor: u64) -> anyhow::Result<Asks> {
        let target = Target::parse(name).map_err(|failure| anyhow::anyhow!("the peers' name: {}", failure.message))?;
        anyhow::ensure!(
            !target.https,
            "the peers' name is looked up and each reader behind it is asked at its own address, which no certificate is for: give it as http://name:port. What readers say to each other is sealed with what their secret makes, and nothing between them reads it or changes it"
        );
        let (host, port, prefix) = (target.host.clone(), target.port, target.prefix.clone());
        let lookup: Lookup = Arc::new(move || -> Pin<Box<dyn Future<Output = std::io::Result<Vec<String>>> + Send>> {
            let host = host.clone();
            Box::pin(async move { Ok::<Vec<String>, std::io::Error>(tokio::net::lookup_host((host.as_str(), port)).await?.map(|address| address.to_string()).collect()) })
        });
        let reach: Reach = Arc::new(move |address: &str| -> anyhow::Result<Client> {
            let resolved = Resolved { endpoint: format!("http://{address}{prefix}"), token: None, ca_file: None, said_by: "what the peers' name answered (--peers-name)".into(), token_withheld: None, connect_timeout: CONNECT_WITHIN };
            Client::new(&resolved).map_err(|failure| anyhow::anyhow!("a peer's address: {}", failure.message))
        });
        Ok(Asks::by(target.url(), lookup, reach, peers, floor, LEFT_OUT).silent_for(Some(SILENT)))
    }

    /// Of the readers that the name `said` answers, which is looked up by
    /// `lookup`, each reached by `reach`: for a test both are functions of
    /// its own, and nothing passes a wire.
    pub(crate) fn by(said: String, lookup: Lookup, reach: Reach, peers: &Peers, floor: u64, left_out: Duration) -> Asks {
        let named = Named { said, lookup, reach, looked: Default::default(), failed: AtomicU64::new(0) };
        Asks { peers: Mutex::new(Vec::new()), door: peers.door().clone(), id: peers.id().to_string(), floor, counting_from: 0, left_out, silent: None, named: Some(named), counts: Counts::default() }
    }

    /// Begin looking the peers' name up: now, and every
    /// [`LOOKED_UP_EVERY`] from when a lookup and what followed from it
    /// are done, on the threads this is called on, for as long as the
    /// reader runs. Nothing is begun for a reader that was started with
    /// its peers' addresses.
    pub fn looks_up(self: &Arc<Self>) {
        if self.named.is_none() {
            return;
        }
        let asks = self.clone();
        tokio::spawn(async move {
            loop {
                asks.looked_up().await;
                tokio::time::sleep(LOOKED_UP_EVERY).await;
            }
        });
    }

    /// One lookup of the peers' name, and what follows from it.
    ///
    /// The addresses it answers are the readers of the deployment, this
    /// one among them where the name answers every reader, as a headless
    /// Service's does. Which reader answers at an address is what the
    /// address says when it is asked ([`Asks::who`]), and nothing of the
    /// address itself. So before an address is asked for a part it has
    /// said that it is a reader of this deployment, ready to answer, of
    /// this reader's build, and not this reader: no question is cut for a
    /// part that would only be refused. It is asked once, at the lookup
    /// that first answers it, and stays what it said for as long as the
    /// name answers it and it gives the parts it is asked for. A peer that
    /// gave no part is asked again which reader it is before it is asked
    /// for another ([`Asks::gave_none`]), and an address that is no peer
    /// is asked again at each lookup: one that was not ready is asked for
    /// parts once it is.
    ///
    /// - The peers are those of this answer and no others. An address the
    ///   name no longer answers is forgotten, and one that answers nobody
    ///   but this reader leaves it alone at once: the name is taken at its
    ///   word.
    /// - A peer that stays is the peer it was, with the time it is left
    ///   out for.
    /// - Two addresses that say one id are one reader, as one with an
    ///   address of each family is: one peer, at the first of them.
    /// - A lookup that fails, or does not answer in [`LOOKUP_WITHIN`], is
    ///   counted and changes nothing for [`KEPT`] from the last answer:
    ///   past that the reader asks nobody until the name answers again.
    ///   The first lookup failing is no different, and the reader starts.
    ///
    /// A line is said when the peers are not those there were, or when an
    /// address is asked for no part for another reason than before; a
    /// lookup that changes nothing says nothing.
    pub(crate) async fn looked_up(&self) {
        let Some(named) = &self.named else { return };
        let mut looked = named.looked.lock().await;
        let answered = match tokio::time::timeout(LOOKUP_WITHIN, (named.lookup)()).await {
            Ok(Ok(answered)) => answered,
            failed => {
                let why = match failed {
                    Ok(Err(err)) => err.to_string(),
                    _ => format!("no answer within {} s", LOOKUP_WITHIN.as_secs()),
                };
                named.failed.fetch_add(1, Relaxed);
                if !std::mem::replace(&mut looked.failing, true) {
                    eprintln!("the reader's peers: the lookup of {} failed ({why}): the peers of its last answer are kept for {} s from that answer, and then the reader asks nobody until the name answers", named.said, KEPT.as_secs());
                }
                let kept = looked.answered.is_some_and(|answered| answered.elapsed() < KEPT);
                if !kept && !looked.known.is_empty() {
                    looked.known.clear();
                    self.left(named, &mut looked);
                }
                return;
            }
        };
        looked.answered = Some(tokio::time::Instant::now());
        if std::mem::take(&mut looked.failing) {
            eprintln!("the reader's peers: the lookup of {} is answered again", named.said);
        }
        let answered: BTreeSet<String> = answered.into_iter().collect();
        looked.known.retain(|address, _| answered.contains(address));
        // Asked which reader it is: an address that is new, one that was no peer, and a
        // peer that gave no part since it last said.
        let asked: Vec<&String> = answered
            .iter()
            .filter(|address| match looked.known.get(*address) {
                Some(Is::Itself) => false,
                Some(Is::Peer(peer)) => peer.doubted.load(Relaxed),
                Some(Is::No(_)) | None => true,
            })
            .collect();
        let mut said: Vec<(String, Said)> = Vec::with_capacity(asked.len());
        for some in asked.chunks(ASKED_AT_ONCE) {
            let mut asking = Vec::with_capacity(some.len());
            for &address in some {
                asking.push(async move { (address.clone(), self.who(named, address).await) });
            }
            said.extend(futures::future::join_all(asking).await);
        }
        for (address, said) in said {
            let is = match (said, looked.known.remove(&address)) {
                (Said::Itself, _) => Is::Itself,
                (Said::Peer { id, .. }, Some(Is::Peer(peer))) if peer.id == id => {
                    peer.doubted.store(false, Relaxed);
                    Is::Peer(peer)
                }
                (Said::Peer { id, client }, _) => Is::Peer(Peer::new(address.clone(), id, client)),
                (Said::No(why), _) => Is::No(why),
            };
            looked.known.insert(address, is);
        }
        self.left(named, &mut looked);
    }

    /// Which reader answers at `address`, by what it says at [`WHO`] to a
    /// reader that shows that it has the deployment's secret, and shows
    /// itself: its id and its build.
    async fn who(&self, named: &Named, address: &str) -> Said {
        match (named.reach)(address) {
            Ok(client) => self.who_is(client).await,
            Err(_) => Said::No(Not::Away),
        }
    }

    /// The same of the reader that `client` reaches. One small request, on
    /// a connection of its own, as a part's is.
    async fn who_is(&self, client: Client) -> Said {
        match tokio::time::timeout(SAID_WITHIN, self.met(&client, &format!("{WHO}?{TAKES_PARTS}"))).await {
            Ok(Ok((_, shown))) if shown.id == self.id => Said::Itself,
            Ok(Ok((_, shown))) if shown.build != crate::shared::build() => Said::No(Not::Build(shown.build)),
            Ok(Ok((_, shown))) => Said::Peer { id: shown.id, client },
            Ok(Err(NotMet::Said(503, _))) => Said::No(Not::NotReady),
            Ok(Err(NotMet::Said(409, _))) => Said::No(Not::Over),
            Ok(Err(NotMet::Said(other, _))) => Said::No(Not::NoPeer(other)),
            Ok(Err(NotMet::NotShown)) => Said::No(Not::NotShown),
            Ok(Err(NotMet::Failed(_))) | Err(_) => Said::No(Not::Away),
        }
    }

    /// Asks the reader that `client` reaches which it is, `at` the readers'
    /// own path, and holds what it says to the deployment's secret: the
    /// bytes this reader asked with, and what the other has shown. Neither
    /// has said anything to the other then but which reader it is.
    async fn met(&self, client: &Client, at: &str) -> std::result::Result<(crate::door::Asks, Shown), NotMet> {
        let (asks, borne) = self.door.asks();
        let mut reply = client.bearing(HeaderName::from_static(PEER), header(&borne)).send(hyper::Method::GET, at, None, None, false).await.map_err(NotMet::Failed)?;
        if reply.status != 200 {
            return Err(NotMet::Said(reply.status, reply.first(MOST_SAID).await));
        }
        let said = reply.collect(MOST_SAID).await.map_err(NotMet::Failed)?;
        let shown = said.and_then(|said| self.door.shown(&asks, &serde_json::from_slice::<Value>(&said).ok()?));
        Ok((asks, shown.ok_or(NotMet::NotShown)?))
    }

    /// The peers that `looked` leaves, in the place of those there were,
    /// and a line that says who came and who went where it is not the
    /// same.
    fn left(&self, named: &Named, looked: &mut Looked) {
        let mut ids = BTreeSet::new();
        let now: Vec<Arc<Peer>> = looked
            .known
            .values()
            .filter_map(|is| match is {
                Is::Peer(peer) if ids.insert(peer.id.as_str()) => Some(peer.clone()),
                _ => None,
            })
            .collect();
        let not_asked: Vec<String> = looked
            .known
            .iter()
            .filter_map(|(address, is)| match is {
                Is::Itself => Some(format!("{address} (this reader)")),
                Is::Peer(peer) if !now.iter().any(|kept| Arc::ptr_eq(kept, peer)) => Some(format!("{address} (the reader that {} is)", now.iter().find(|kept| kept.id == peer.id).map_or("another", |kept| kept.said.as_str()))),
                Is::Peer(_) => None,
                Is::No(why) => Some(format!("{address} ({why})")),
            })
            .collect();
        let not_asked = listed(&not_asked);
        let mut peers = self.peers.lock().expect(HELD);
        let came: Vec<String> = now.iter().filter(|peer| !among(peers.as_slice(), peer)).map(|peer| peer.said.clone()).collect();
        let went: Vec<String> = peers.iter().filter(|peer| !among(now.as_slice(), peer)).map(|peer| peer.said.clone()).collect();
        if !came.is_empty() || !went.is_empty() || not_asked != looked.not_asked {
            eprintln!("the reader's peers by {}: {} now; came: {}; went: {}; asked for no part: {not_asked}", named.said, now.len(), listed(&came), listed(&went));
        }
        looked.not_asked = not_asked;
        *peers = now;
    }

    /// How many peers a question asked now would be asked of, and how many
    /// lookups of the peers' name gave no answer.
    pub(crate) fn counted(&self) -> (usize, u64) {
        (self.at_hand().len(), self.named.as_ref().map_or(0, |named| named.failed.load(Relaxed)))
    }

    /// What this reader has asked of its peers since it started: the
    /// questions it asked in parts, the parts of those that it asked of
    /// peers, those of them it ran in the peer's place, and those that
    /// were lost ([`Counts`]).
    pub(crate) fn asked(&self) -> [u64; 4] {
        let Counts { questions, parts, here, lost, .. } = &self.counts;
        [questions, parts, here, lost].map(|count| count.load(Relaxed))
    }

    /// The parts that peers did not give, or not all of, since it started,
    /// by what each lacked.
    pub(crate) fn not_given(&self) -> [u64; Lacks::ALL.len()] {
        std::array::from_fn(|nth| self.counts.not_given[nth].load(Relaxed))
    }

    /// A question is asked in `of` parts, all but this reader's own of its
    /// peers.
    pub(crate) fn in_parts(&self, of: usize) {
        self.counts.questions.fetch_add(1, Relaxed);
        self.counts.parts.fetch_add(of.saturating_sub(1) as u64, Relaxed);
    }

    /// This reader runs a part of the question that `divided` is of in the
    /// place of the peer it was asked of.
    pub(crate) fn runs_here(&self, divided: &Divided) {
        divided.here.fetch_add(1, Relaxed);
        self.counts.here.fetch_add(1, Relaxed);
    }

    /// The bytes a question is forecast to read from which it is asked in
    /// parts.
    pub(crate) fn floor(&self) -> u64 {
        self.floor
    }

    /// The indexes a count has to ask from which it is asked in parts
    /// ([`Asks::counting_from`]).
    pub fn counted_from(&self) -> usize {
        self.counting_from
    }

    /// Why a count that the dictionaries of `indexes` files' indexes alone
    /// tell is this reader's own, where it is ([`Asks::counting_from`]).
    pub(crate) fn counts_alone(&self, indexes: usize) -> Option<OneReader> {
        match indexes {
            _ if self.counting_from == 0 => None,
            0 => Some(OneReader::List),
            few if few < self.counting_from => Some(OneReader::FewIndexes),
            _ => None,
        }
    }

    /// The peers a question asked now is asked of: those that are not
    /// left out, and no more of them than a question has parts for beside
    /// this reader's own, which a name may answer where the addresses a
    /// reader is started with may not be.
    pub(crate) fn at_hand(&self) -> Vec<Arc<Peer>> {
        let now = Instant::now();
        let peers = self.peers.lock().expect(HELD);
        peers.iter().filter(|peer| peer.at_hand(now)).take(MOST_PARTS - 1).cloned().collect()
    }

    /// `peer` gave no part of a question, or not all of one, for `why`: it
    /// is counted, and the peer is left out of the questions asked in the
    /// time that follows, unless what stood in the way is the question's own
    /// ([`NoPart`]). One that was not reached, or of which nothing came, is
    /// left out until it has said that it is there. The log is told once a
    /// while, in words that hold nothing of a question. It is told too of a
    /// part that came and did not fit, though its peer goes on being asked:
    /// were a peer's never to fit, it would be asked for each question's in
    /// vain.
    pub(crate) fn gave_none(self: &Arc<Self>, peer: &Arc<Peer>, why: &NoPart) {
        self.counts.not_given[why.lacks as usize].fetch_add(1, Relaxed);
        let now = Instant::now();
        if why.lacks.is_the_questions() {
            if why.unfit && peer.is_told_of(why.lacks, now) {
                eprintln!("the reader's peers: {} gave a part of a question that does not fit with the others: it was planned on the same terms, and has other columns or is cut at another place. This reader runs that part itself or answers alone, and goes on asking that one for its parts of other questions", peer.said);
            }
            return;
        }
        *peer.out.lock().expect(HELD) = now.checked_add(self.left_out);
        // Where the peers are looked up, it says again which reader it is before it is
        // asked for another part: the reader that was at its address may have gone, and
        // another may have come there.
        let gone = matches!(why.lacks, Lacks::Reach | Lacks::Certificate | Lacks::Word);
        peer.doubted.store(gone || self.named.is_some(), Relaxed);
        if gone && self.named.is_none() {
            self.asks_after(peer);
        }
        if !peer.is_told_of(why.lacks, now) {
            return;
        }
        let until = if peer.doubted.load(Relaxed) { "until it has said that it is there" } else { "for some seconds" };
        eprintln!("the reader's peers: {} gave no part of a question: {}{}. This reader answers without it, and asks that one for none {until}", peer.said, why.lacks.in_words(), if why.lacks.words_are_told() { format!(" ({})", why.why) } else { String::new() });
    }

    /// Asks `peer`, aside from any question, every so often whether it is
    /// there, until it says so: from then on it is asked for parts again.
    /// For a peer whose address this reader was started with. One that a
    /// name answers is asked at each lookup of the name
    /// ([`Asks::looked_up`]).
    fn asks_after(self: &Arc<Self>, peer: &Arc<Peer>) {
        if peer.asked_after.swap(true, Relaxed) {
            return;
        }
        // Not kept by this: the asking ends with the reader that asks.
        let (asks, peer, every) = (Arc::downgrade(self), peer.clone(), self.left_out);
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(every).await;
                let Some(asks) = asks.upgrade() else { return };
                match asks.who_is(peer.client.clone()).await {
                    // Whichever reader it is: a peer named by its address is the one its
                    // operator named, and what it does not answer it refuses.
                    Said::Itself | Said::Peer { .. } | Said::No(Not::Build(_) | Not::NoPeer(_) | Not::NotShown) => break,
                    Said::No(Not::Away | Not::NotReady | Not::Over) => {}
                }
            }
            peer.asked_after.store(false, Relaxed);
            peer.doubted.store(false, Relaxed);
            eprintln!("the reader's peers: {} says that it is there, and is asked for parts again", peer.said);
        });
    }

    /// Ask `peer` for part `part` of `of` of the question `asking` says,
    /// asked at `asked_ns` with its tables at `versions`: once it has shown
    /// that it is a peer, each time, on a connection of its own. The asking is
    /// begun here and goes on by itself; let go of, it ends, and with it
    /// the peer's work on the part. It is the question's work, as a scan's
    /// reading is ([`crate::whose`]), and what is held of the reply is
    /// counted to the question by `room`, which is the question's own
    /// ([`Read`]).
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn ask(self: &Arc<Self>, peer: &Arc<Peer>, asking: &Asking<'_>, part: usize, of: usize, asked_ns: i64, versions: &BTreeMap<String, At>, room: &Arc<dyn MemoryPool>) -> Asked {
        let mut body = json!({"query": asking.words.text, "share": Sent::said(part, of, asked_ns, versions), "workspaces": asking.workspaces});
        // The values the question names go beside it, as they came. A
        // question without any is asked in the words it was before.
        if !asking.words.values.is_empty() {
            body["values"] = asking.words.values.iter().map(crate::values::Value::said).collect();
        }
        // The time the question has left is the part's, and a little more:
        // this reader says when the question's time is over, and lets go of
        // the part then ([`PART_OVER`]).
        if let Some(until) = asking.until {
            let left = until.saturating_duration_since(tokio::time::Instant::now()).saturating_add(PART_OVER);
            body["timeout_ms"] = json!((left.as_millis() as u64).max(1));
        }
        let (from, asks, silent) = (peer.clone(), self.clone(), self.silent);
        let read = Read::counted(MemoryConsumer::new("a part of the question from a peer").register(room));
        let reply = tokio::spawn(crate::whose::done_for_this(async move {
            let client = &from.client;
            let (met, shown) = heard(silent, asks.met(client, WHO)).await?.map_err(NoPart::not_met)?;
            if shown.id == asks.id {
                return Err(NoPart::of(Lacks::Version, "it is this reader itself"));
            }
            if shown.build != crate::shared::build() {
                return Err(NoPart::of(Lacks::Version, format!("it is of the build [{}], and this reader of [{}]", shown.build, crate::shared::build())));
            }
            let (borne, sealed, opens) = asks.door.seals(&met, &shown, body.to_string().as_bytes());
            drop(body);
            // Until a piece of the reply was opened nothing says that a peer sent any of it: its head
            // and its first piece have one time to come in between them.
            let mut reply = heard(silent, async {
                let reply = client.bearing(HeaderName::from_static(PEER), header(&borne)).send(hyper::Method::POST, WHO, None, Some(sealed), false).await.map_err(NoPart::failed)?;
                // It has shown that it is a peer: one that does not take the request now for the one
                // sealed for it is another, or was sent another.
                if reply.status == 403 {
                    return Err(NoPart::of(Lacks::Version, "the request was not taken for the one sealed for the reader that said which it is, 403: either the address leads to more than one reader and another was sent it, where an address is to be one reader's, or what stands between the two changed it on its way"));
                }
                Opening::of(reply, opens, silent).await
            })
            .await??;
            if reply.status() != 200 {
                let said = reply.first(MOST_SAID).await?;
                return Err(NoPart::said(reply.status(), &kind_of(&said), format!("it replied {}: {}", reply.status(), String::from_utf8_lossy(&said).trim())));
            }
            Coming::begun(from, asks, part, of, reply, read).await
        }));
        Asked { peer: peer.clone(), part, reply: Ended(reply) }
    }
}

/// The kind that a refusal says of itself.
fn kind_of(said: &[u8]) -> String {
    serde_json::from_slice::<Value>(said).ok().and_then(|said| Some(said.get("kind")?.as_str()?.to_string())).unwrap_or_default()
}

/// A peer's reply, opened as it comes ([`crate::door`]).
///
/// What counts as something of the peer's is a piece of it that has come
/// whole and was opened. Bytes that are no piece yet may be anybody's who
/// stands between the two readers: whoever lets one by every so often would
/// keep the question waiting for as long as it may run.
struct Opening {
    reply: Reply,
    opens: Opens,
    /// The first piece of it, until it is taken.
    first: Option<Vec<u8>>,
    /// How long the peer may give nothing of it.
    silent: Option<Duration>,
}

impl Opening {
    /// `reply`, where it is one that a peer sealed, from its first piece on.
    /// One that is not is nobody's word: its status and its words say why
    /// there is no part, and nothing of the question.
    async fn of(mut reply: Reply, opens: Opens, silent: Option<Duration>) -> std::result::Result<Opening, NoPart> {
        if reply.content_type() == SEALED {
            let mut opening = Opening { reply, opens, first: None, silent };
            opening.first = opening.piece().await?;
            return Ok(opening);
        }
        let said = reply.first(MOST_SAID).await;
        Err(NoPart::unsealed(reply.status, &said))
    }

    fn status(&self) -> u16 {
        self.reply.status
    }

    /// What came next, opened. `None`: the reply has ended. No longer is
    /// waited for it than the peer may be silent, whatever comes meanwhile
    /// that is no whole piece.
    async fn chunk(&mut self) -> std::result::Result<Option<Vec<u8>>, NoPart> {
        match self.first.take() {
            Some(first) => Ok(Some(first)),
            None => heard(self.silent, self.piece()).await?,
        }
    }

    /// The same, however long it takes.
    async fn piece(&mut self) -> std::result::Result<Option<Vec<u8>>, NoPart> {
        let (mut plain, opened) = (Vec::new(), self.opens.opened());
        while let Some(bytes) = self.reply.chunk().await.map_err(NoPart::failed)? {
            self.opens.take(self.reply.status.to_string().as_bytes(), &bytes, &mut plain).map_err(|changed| NoPart::of(Lacks::Secret, changed))?;
            if self.opens.opened() > opened {
                return Ok(Some(plain));
            }
        }
        match self.opens.whole() {
            true => Ok(None),
            false => Err(NoPart::peers("the reply was cut short within what its reader sealed".to_string())),
        }
    }

    /// The first bytes of it, `most` at the most.
    async fn first(&mut self, most: usize) -> std::result::Result<Vec<u8>, NoPart> {
        let mut first = Vec::new();
        while first.len() < most {
            let Some(more) = self.chunk().await? else { break };
            first.extend_from_slice(&more);
        }
        first.truncate(most);
        Ok(first)
    }
}

/// What `waits` for a peer comes to, unless nothing comes for `silent`.
///
/// The time is a thread's to count, and this reader's threads may all be at
/// other work when it is over: then it is seen late, and what the peer said
/// meanwhile was not taken either, by whoever takes what its connection
/// brings. So a time that is seen to be over late is counted again.
async fn heard<T>(silent: Option<Duration>, waits: impl Future<Output = T>) -> std::result::Result<T, NoPart> {
    let Some(silent) = silent else { return Ok(waits.await) };
    let mut waits = std::pin::pin!(waits);
    loop {
        let over = tokio::time::Instant::now() + silent;
        match tokio::time::timeout_at(over, &mut waits).await {
            Ok(came) => return Ok(came),
            Err(_) if over.elapsed() > silent / 10 => {}
            Err(_) => return Err(NoPart::of(Lacks::Word, format!("nothing came of it for {} s, no whole piece of a reply and not even that its reader is there", silent.as_secs_f64()))),
        }
    }
}

/// Whether `peer` is one of `those`: the very peer, and not another at
/// its address.
fn among(those: &[Arc<Peer>], peer: &Arc<Peer>) -> bool {
    those.iter().any(|other| Arc::ptr_eq(other, peer))
}

/// What a request bears to show who sends it, as its header has it.
fn header(borne: &str) -> HeaderValue {
    HeaderValue::from_str(borne).expect("hex digits, and a dot between them")
}

/// `those` with commas between them, or that there are none.
fn listed(those: &[String]) -> String {
    match those.is_empty() {
        true => "none".to_string(),
        false => those.join(", "),
    }
}

/// What a question is asked of the peers with, beside what the reader
/// makes of it: its words as they came, with the values they name, the
/// workspaces whose tables its asker may read (none said, every one's), and
/// when it is given up.
pub(crate) struct Asking<'a> {
    pub(crate) words: crate::values::Words<'a>,
    pub(crate) workspaces: Option<&'a [String]>,
    pub(crate) until: Option<tokio::time::Instant>,
}

/// A task that is ended with whatever holds this.
struct Ended<T>(tokio::task::JoinHandle<T>);

impl<T> Drop for Ended<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// What a peer that gave no part of a question lacked, or that nothing was
/// lacking but in the question itself.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Lacks {
    /// The question holds a mistake of its asker's, which every reader of
    /// it finds, this one in its own part; or its parts do not fit: they
    /// were planned on the same terms, and have other columns where they
    /// are cut, or the same in another order, or are cut at another place.
    /// A plan is made of the files of its part, so readers that are all of
    /// one build and set alike can make such plans of one question
    /// ([`NoPart::unfit`]).
    Question,
    /// The question needs more memory than it may hold, at the peer or
    /// here: no lack of the peer's, or an asker of such questions would
    /// keep every peer left out, and everybody's questions to one reader.
    Memory,
    /// It was not reached.
    Reach,
    /// It was reached by `https`, and its certificate is none this reader
    /// takes, or no session was made.
    Certificate,
    /// Nothing came of it for as long as a peer may be silent.
    Word,
    /// It does not take this reader for one of its deployment, or does not
    /// show that it is one; or what came of it was not sealed by one.
    Secret,
    /// It has no place for the part, or is not ready.
    Place,
    /// It refuses the part: it is of another release, or does not have the
    /// table, or not at the version it was told.
    Version,
    /// It could not be answered in the time its question has.
    Time,
    /// Anything else: it failed, or its reply is no part's.
    Answer,
}

impl Lacks {
    pub(crate) const ALL: [Lacks; 10] = [Lacks::Question, Lacks::Memory, Lacks::Reach, Lacks::Certificate, Lacks::Word, Lacks::Secret, Lacks::Place, Lacks::Version, Lacks::Time, Lacks::Answer];

    /// As `/metrics` names it.
    pub(crate) fn name(self) -> &'static str {
        match self {
            Lacks::Question => "question",
            Lacks::Memory => "memory",
            Lacks::Reach => "away",
            Lacks::Certificate => "certificate",
            Lacks::Word => "silent",
            Lacks::Secret => "secret",
            Lacks::Place => "busy",
            Lacks::Version => "refused",
            Lacks::Time => "time",
            Lacks::Answer => "failed",
        }
    }

    /// Whether it is the question's own, and no lack of the peer's.
    fn is_the_questions(self) -> bool {
        matches!(self, Lacks::Question | Lacks::Memory)
    }

    fn in_words(self) -> &'static str {
        match self {
            Lacks::Question => "the question does not hold, or its parts are not planned alike",
            Lacks::Memory => "the question may hold no more memory",
            Lacks::Reach => "it was not reached",
            Lacks::Certificate => "there is no TLS session with it",
            Lacks::Word => "it does not answer",
            Lacks::Secret => "one of the two does not show the other that it has this deployment's secret, or what came was not sealed with it. Both are to be started with one (--peer-secret), and the address is to lead to the peer itself",
            Lacks::Place => "it has no place for one",
            Lacks::Version => "it refused the part",
            Lacks::Time => "it had not answered when the question's time was over",
            Lacks::Answer => "it failed, or did not answer as a peer does; its own log may say why",
        }
    }

    /// Whether the words beside it are a reader's of itself, or of a
    /// connection, and hold nothing of what was asked.
    fn words_are_told(self) -> bool {
        matches!(self, Lacks::Reach | Lacks::Certificate | Lacks::Word | Lacks::Place | Lacks::Version)
    }
}

/// Why a part does not come from a peer, or not all of it, and whose that
/// is. A peer is left out of the questions that follow for what it lacks,
/// and not for what the question lacks ([`Lacks`]): an asker whose questions
/// are mistaken would keep every peer left out, and everybody's questions
/// to one reader.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct NoPart {
    /// In words.
    pub(crate) why: String,
    pub(crate) lacks: Lacks,
    /// Whether it is this reader that has no room for what the peer sent:
    /// the question may hold no more here. That is no lack of the peer's,
    /// and running the part here would take more room and not less.
    pub(crate) no_room: bool,
    /// Whether the part came, planned on the terms of the question's others,
    /// and does not fit with them ([`NoPart::unfit`]).
    unfit: bool,
}

impl NoPart {
    pub(crate) fn of(lacks: Lacks, why: impl Into<String>) -> NoPart {
        NoPart { why: why.into(), lacks, no_room: false, unfit: false }
    }

    /// A part came and was `refused` where it was to be put with the
    /// others. Where it was planned on the asking reader's own terms
    /// (`on_our_terms`) that is no lack of the peer's, whatever its columns
    /// are and wherever it is cut: the peer is of this reader's build, has
    /// the table at the question's version and deals it as this one does,
    /// and the two plans differ by the files they are made for. It is asked
    /// for its parts of the questions that follow. On other terms it is a
    /// reader that was set otherwise, or answered another question.
    pub(crate) fn unfit(on_our_terms: bool, refused: DataFusionError) -> NoPart {
        let lacks = if on_our_terms { Lacks::Question } else { Lacks::Version };
        NoPart { unfit: on_our_terms, ..NoPart::of(lacks, refused.to_string()) }
    }

    /// What the peer lacks, or what is not known to be the question's.
    pub(crate) fn peers(why: impl Into<String>) -> NoPart {
        NoPart::of(Lacks::Answer, why)
    }

    /// What went wrong between this reader and the peer.
    fn failed(failure: siglake_client::failure::Failure) -> NoPart {
        use siglake_client::failure::Kind;
        let lacks = match failure.kind {
            Kind::Connect if failure.message.contains("TLS") => Lacks::Certificate,
            Kind::Connect | Kind::Incomplete => Lacks::Reach,
            _ => Lacks::Answer,
        };
        NoPart::of(lacks, failure.message)
    }

    /// Why there is no part of a reader that has not shown which it is.
    fn not_met(why: NotMet) -> NoPart {
        match why {
            NotMet::Failed(failure) => NoPart::failed(failure),
            NotMet::Said(status, said) => NoPart::unsealed(status, &said),
            NotMet::NotShown => NoPart::of(Lacks::Secret, "what answers there does not show that it has this deployment's secret"),
        }
    }

    /// What was said with `status` and was not sealed: by a peer that did
    /// not open what it was sent, or by something else that answers in its
    /// place. Whatever it says is wrong is taken to be a lack of the peer's,
    /// and its words are written so that they are one line of a log.
    fn unsealed(status: u16, said: &[u8]) -> NoPart {
        // A reader that was not given a secret does not know the path a part is asked at.
        if status == 404 {
            return NoPart::of(Lacks::Secret, "it answers no reader: was it started with the deployment's secret?");
        }
        // A reader refuses a request for a part by its length before it looks at what it bears,
        // and says nothing of that in its own log.
        if status == 413 {
            return NoPart::of(Lacks::Version, "it, or a proxy in front of it, takes no request for a part as long as this one, 413: the readers of a deployment are to be told one --max-question-bytes, and a proxy in front of a reader is to take a body of as much and a quarter of a mebibyte more");
        }
        if status == 411 {
            return NoPart::of(Lacks::Version, "it was not told how long the request is, 411: what stands between the two readers is to hand on content-length");
        }
        let why = NoPart::said(status, &kind_of(said), format!("it replied {status}: {:?}", String::from_utf8_lossy(said).trim()));
        let lacks = if why.lacks.is_the_questions() { Lacks::Answer } else { why.lacks };
        NoPart { lacks, ..why }
    }

    /// What the peer said went wrong, of the kind it said, with the status
    /// it said it by.
    fn said(status: u16, kind: &str, why: String) -> NoPart {
        let lacks = match kind {
            "question" => Lacks::Question,
            "memory" => Lacks::Memory,
            "busy" | "long" => Lacks::Place,
            "part" if status == 403 => Lacks::Secret,
            "part" => Lacks::Version,
            // This reader has planned the question, so the table is one here.
            "table" => return NoPart::of(Lacks::Version, "it does not have the question's table: were both told the same tables, or one catalog?"),
            "time" => Lacks::Time,
            _ => Lacks::Answer,
        };
        NoPart::of(lacks, why)
    }

    /// What this reader's own count of memory said when it was asked for
    /// room for more of the reply.
    fn no_room(refused: DataFusionError) -> NoPart {
        let why = match refused {
            DataFusionError::ResourcesExhausted(said) => said,
            other => other.to_string(),
        };
        NoPart { no_room: true, ..NoPart::of(Lacks::Memory, why) }
    }
}

impl From<String> for NoPart {
    fn from(why: String) -> NoPart {
        NoPart::peers(why)
    }
}

impl From<NotTaken> for NoPart {
    fn from(why: NotTaken) -> NoPart {
        match why {
            NotTaken::Unread(why) => NoPart::peers(why),
            NotTaken::NoRoom(refused) => NoPart::no_room(refused),
        }
    }
}

impl fmt::Display for NoPart {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(&self.why)
    }
}

/// A part that was asked of a peer, while its reply is waited for.
pub(crate) struct Asked {
    pub(crate) peer: Arc<Peer>,
    pub(crate) part: usize,
    reply: Ended<std::result::Result<Coming, NoPart>>,
}

impl Asked {
    /// Ask for it no more, and be told when the asking has ended and holds
    /// nothing.
    pub(crate) async fn let_go(mut self) {
        self.reply.0.abort();
        let _ = (&mut self.reply.0).await;
    }

    /// The part as it comes, once its reply has begun; or why it does not
    /// come.
    pub(crate) async fn begun(mut self) -> std::result::Result<Coming, NoPart> {
        match (&mut self.reply.0).await {
            Ok(begun) => begun,
            Err(ended) => Err(NoPart::peers(format!("the asking ended without its reply: {ended}"))),
        }
    }
}

/// Why a question of a reader that has peers was answered by that reader
/// alone.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OneReader {
    /// It is of a kind that costs more in parts than in one reader, or has
    /// none: as it was asked, or by the plan of its own part
    /// ([`crate::shared::alone`], [`crate::shared::Cut::alone`]).
    Kind,
    /// It is long to plan ([`PLANNED_BY_EACH`]).
    LongToPlan,
    /// It is forecast to read less than the reader's floor.
    ReadsLittle,
    /// The dictionaries of fewer indexes tell it than the reader asks its
    /// peers from ([`Asks::counting_from`]).
    FewIndexes,
    /// The table's list of files answers it.
    List,
    /// No peer was at hand.
    NoPeer,
    /// There was no room for its parts when they were planned.
    NoRoom,
    /// A part it was to run itself, its own or one that a peer did not give,
    /// was refused by this reader.
    Refused,
}

impl OneReader {
    /// The word for it in an answer's `stats`.
    pub(crate) fn name(self) -> &'static str {
        match self {
            OneReader::Kind => "kind",
            OneReader::LongToPlan => "long_to_plan",
            OneReader::ReadsLittle => "reads_little",
            OneReader::FewIndexes => "few_indexes",
            OneReader::List => "list",
            OneReader::NoPeer => "no_peer",
            OneReader::NoRoom => "no_room",
            OneReader::Refused => "refused",
        }
    }
}

/// What a reader that has peers told of a question before it asked them, for
/// what is said of answering it.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct Decided {
    /// Why the reader answered it alone. `None` of one asked in parts.
    pub(crate) one_reader: Option<OneReader>,
    /// How many indexes it has to ask, where that is all its work
    /// ([`crate::provider::Forecast::indexes`]).
    pub(crate) indexes: Option<usize>,
}

/// How a question was asked in parts, for what is said of answering it.
#[derive(Debug)]
pub(crate) struct Divided {
    /// How many parts, this reader's own among them.
    pub(crate) of: usize,
    /// Which of the places its plan is cut at.
    pub(crate) cut: Kind,
    /// Whether a part gives its rows when it has read all it reads, and
    /// its end with them: the parts of a sort that keeps a few rows
    /// ([`crate::shared::Cut::keeps_a_few`]). The plan of the answer is
    /// done with such a part when it has the rows it wants of it, which
    /// may be before it asks for the part's end; so a batch of one is
    /// handed on once what follows it has come ([`Coming::next`]), and a
    /// part that gave its few rows in one batch has said what it took
    /// when they are handed on.
    pub(crate) at_their_ends: bool,
    /// The parts this reader ran in a peer's place.
    pub(crate) here: AtomicUsize,
    /// What the peers' parts said they took ([`Divided::told`]).
    took: Took,
    /// The turn of a part whose plan is made while the answer is worked
    /// out, its peer having been lost: one is made at a time, however many
    /// are lost at once. What a plan takes to be made is bounded for each
    /// question ([`crate::chains`]) and counted to none, so a question of
    /// eight parts would take it seven times over.
    plans: tokio::sync::Mutex<()>,
}

/// What the parts of a question that its reader's peers answered took, as
/// each said at its end, summed: how many of them said, what their plans
/// left their scans to read ([`PLANNED`]) and the bytes they read of the
/// store.
#[derive(Debug, Default)]
struct Took {
    parts: AtomicUsize,
    planned: [AtomicU64; PLANNED.len()],
    read: AtomicU64,
}

/// What a plan left its scans to read, as what is said of answering a
/// question names each of them under `planned`, in the order a question
/// counts them in ([`crate::lanes::Question::planned`]).
pub(crate) const PLANNED: [&str; 5] = ["files", "row_groups", "rows", "bytes", "bytes_at_most"];

impl Divided {
    /// Of a question asked in `of` parts whose plan is cut at `cut`.
    pub(crate) fn of(of: usize, cut: Kind, at_their_ends: bool) -> Divided {
        Divided { of, cut, at_their_ends, here: AtomicUsize::new(0), took: Took::default(), plans: Default::default() }
    }

    /// How the question was asked: of how many parts, where its plan was
    /// cut, how many of the parts this reader ran in a peer's place, and
    /// how many of its peers' parts are in the sums of what answering it
    /// took ([`Divided::took`]).
    pub(crate) fn said(&self) -> Value {
        json!({"of": self.of, "cut": self.cut.to_string(), "run_here": self.here.load(Relaxed), "summed": self.took.parts.load(Relaxed)})
    }

    /// A peer's part ended whole, and its reply says in `stats` what
    /// answering it took, as a reader says of any question: what the
    /// part's plan left its scans to read and what it read of the store
    /// are the question's, with this reader's own.
    fn told(&self, stats: &Value) {
        let said = |of: Option<&Value>| of.and_then(Value::as_u64).unwrap_or(0);
        for (sum, key) in self.took.planned.iter().zip(PLANNED) {
            sum.fetch_add(said(stats.get("planned").and_then(|planned| planned.get(key))), Relaxed);
        }
        self.took.read.fetch_add(said(stats.get("read_bytes")), Relaxed);
        self.took.parts.fetch_add(1, Relaxed);
    }

    /// What the peers' parts took, of those that said so before the
    /// answer was done: what their plans left their scans to read, each
    /// of [`PLANNED`], and the bytes they read of the store. A part this
    /// reader ran in a peer's place is not in it: that is this reader's
    /// own work, counted to its question as its own part is.
    pub(crate) fn took(&self) -> ([u64; PLANNED.len()], u64) {
        (std::array::from_fn(|nth| self.took.planned[nth].load(Relaxed)), self.took.read.load(Relaxed))
    }
}

/// A part's reply as it is read: its bytes in, as they arrive, and out of
/// them the batches of its Arrow stream and how the part ended. Nothing
/// here waits for anything.
///
/// What is held of a reply is counted to the question ([`Read::holds`]):
/// the frame that is coming, from when it says how long it is; what its
/// batch is to hold once it is unpacked, as the frame says it, before it is
/// ([`unpacked`]); and the batches that have come and were not taken. A
/// frame is a batch as the peer made it, and the states of a few groups may
/// be as long as their rows are: a reader that asked seven others held a
/// frame of each before anything of its plan had counted a byte. The batch
/// that was taken last is counted until the next is asked for, twice over
/// ([`Read::next`]). From then on it is with
/// the steps of the plan, which count what they keep.
pub(crate) struct Read {
    /// Bytes that are not yet a whole frame.
    held: Vec<u8>,
    decoder: StreamDecoder,
    /// Each with the bytes it holds.
    batches: VecDeque<(RecordBatch, usize)>,
    /// The bytes of the batch that was taken last.
    taken: usize,
    /// What the question is counted to hold of the reply. `None`: it is
    /// counted to nobody.
    room: Option<MemoryReservation>,
    /// The rows of the batches read so far.
    rows: u64,
    /// What the last frame says, once it has come.
    ended: Option<Value>,
}

/// Why the bytes of a reply were not taken.
#[derive(Debug)]
pub(crate) enum NotTaken {
    /// They are not a part's reply, for what these words say.
    Unread(String),
    /// The question may hold no more, as its count says.
    NoRoom(DataFusionError),
}

impl From<String> for NotTaken {
    fn from(why: String) -> NotTaken {
        NotTaken::Unread(why)
    }
}

impl fmt::Display for NotTaken {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            NotTaken::Unread(why) => f.write_str(why),
            NotTaken::NoRoom(refused) => write!(f, "{refused}"),
        }
    }
}

/// The bytes that the batches in `stream`, whole messages of an Arrow
/// stream, are to hold once they are unpacked, as the messages say it: each
/// packed buffer begins with how long it is unpacked, and is refused where
/// more comes out of it than that. What is not read here is not counted:
/// whoever unpacks the stream says what is wrong with it.
fn unpacked(stream: &[u8]) -> usize {
    /// Of the first message, and what follows it. `None`: no message, or
    /// not a whole one.
    fn first(stream: &[u8]) -> Option<(usize, &[u8])> {
        let length = |at: usize| Some(u32::from_le_bytes(stream.get(at..at + 4)?.try_into().ok()?));
        // Streams of old begin a message with its length, and later ones with four bytes that no length is.
        let begins = if length(0)? == u32::MAX { 4 } else { 0 };
        let said = usize::try_from(length(begins)?).ok()?;
        let body = (begins + 4).checked_add(said)?;
        let message = arrow::ipc::root_as_message(stream.get(begins + 4..body)?).ok()?;
        let ends = body.checked_add(usize::try_from(message.bodyLength()).ok()?)?;
        let (body, after) = (stream.get(body..ends)?, &stream[ends..]);
        let rows = message.header_as_record_batch().or_else(|| message.header_as_dictionary_batch()?.data());
        let Some(rows) = rows else { return Some((0, after)) };
        let packed = rows.compression().is_some();
        let sizes = rows.buffers().into_iter().flatten().map(|buffer| {
            let (at, long) = (usize::try_from(buffer.offset()).ok()?, usize::try_from(buffer.length()).ok()?);
            if !packed || long < 8 {
                return Some(long);
            }
            // Less than none: the bytes that follow were not packed.
            let said = i64::from_le_bytes(body.get(at..at.checked_add(8)?)?.try_into().ok()?);
            Some(usize::try_from(said).unwrap_or(long - 8))
        });
        Some((sizes.fold(0usize, |sum, size| sum.saturating_add(size.unwrap_or(0))), after))
    }
    let (mut left, mut sum) = (stream, 0usize);
    while let Some((size, after)) = first(left) {
        (left, sum) = (after, sum.saturating_add(size));
    }
    sum
}

/// How a part ended, as its reply says.
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum Whole {
    /// Every row of the part came.
    Yes,
    /// The reader that answered it says what went wrong, and of what kind.
    No { kind: String, error: String },
}

impl fmt::Debug for Read {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "Read({} rows, {} bytes of a frame, ended: {})", self.rows, self.held.len(), self.ended.is_some())
    }
}

impl Read {
    /// Of a reply that is counted to nobody.
    #[cfg(test)]
    pub(crate) fn new() -> Read {
        Read { held: Vec::new(), decoder: StreamDecoder::new(), batches: VecDeque::new(), taken: 0, room: None, rows: 0, ended: None }
    }

    /// Of a reply whose bytes are counted by `room`.
    fn counted(room: MemoryReservation) -> Read {
        Read { held: Vec::new(), decoder: StreamDecoder::new(), batches: VecDeque::new(), taken: 0, room: Some(room), rows: 0, ended: None }
    }

    /// The kind and the length of the frame that begins at `at` of what is
    /// held, once its head has come.
    fn frame_at(&self, at: usize) -> Option<(u8, u64)> {
        let head = self.held.get(at..at + FRAME_HEAD)?;
        Some((head[0], u64::from_le_bytes(head[1..].try_into().expect("eight bytes"))))
    }

    /// The bytes held of the reply: of the frame that is coming all of it,
    /// where its head has said how long it is, the batches that wait, and
    /// the one that is with the plan, which makes as much of it again
    /// before it has counted what it made.
    fn holds(&self) -> usize {
        let coming = self.frame_at(0).map_or(0, |(_, length)| FRAME_HEAD + length as usize);
        self.held.len().max(coming) + self.batches.iter().map(|(_, bytes)| bytes).sum::<usize>() + 2 * self.taken
    }

    /// Count what is held, and `more` that is about to be, to the question;
    /// or say that it may hold no more.
    fn counts(&self, more: usize) -> std::result::Result<(), NotTaken> {
        self.room.as_ref().map_or(Ok(()), |room| room.try_resize(self.holds() + more)).map_err(NotTaken::NoRoom)
    }

    /// The next bytes of the reply. `Err` says what of them is not a
    /// part's reply, or that there is no room for them.
    pub(crate) fn take(&mut self, bytes: &[u8]) -> std::result::Result<(), NotTaken> {
        self.held.extend_from_slice(bytes);
        let mut at = 0;
        while let Some((kind, length)) = self.frame_at(at) {
            if length > MOST_OF_A_FRAME {
                return Err(format!("a frame that says it has {length} bytes, which is more than a frame has").into());
            }
            let whole = FRAME_HEAD + length as usize;
            if self.held.len() - at < whole {
                break;
            }
            // Its reader is there, which is said beside whatever else is.
            if kind == PART_THERE && length == 0 {
                at += whole;
                continue;
            }
            if self.ended.is_some() {
                return Err("a frame came after the one that says how the part ended".to_string().into());
            }
            let frame = &self.held[at + FRAME_HEAD..at + whole];
            at += whole;
            match kind {
                PART_ROWS => {
                    let mut stream = Buffer::from(frame);
                    // The last that is held: let go of before its rows are
                    // made, so that a long one is held once beside them.
                    if at == self.held.len() {
                        (self.held, at) = (Vec::new(), 0);
                    }
                    self.counts(stream.len().saturating_add(unpacked(&stream)))?;
                    while !stream.is_empty() {
                        if let Some(batch) = self.decoder.decode(&mut stream).map_err(|err| format!("its Arrow stream is not read: {err}"))? {
                            self.rows += batch.num_rows() as u64;
                            let bytes = get_record_batch_memory_size(&batch);
                            self.batches.push_back((batch, bytes));
                        }
                    }
                }
                PART_ENDED => self.ended = Some(serde_json::from_slice(frame).map_err(|err| format!("how the part ended is not read: {err}"))?),
                other => return Err(format!("a frame of the kind {other}, which is not known").into()),
            }
        }
        self.held.drain(..at);
        if self.ended.is_some() && self.held.first().is_some_and(|kind| *kind != PART_THERE) {
            return Err("more came after the reply said how the part ended".to_string().into());
        }
        self.counts(0)
    }

    /// The columns of the part, with what the reply says beside them, once
    /// the first of its Arrow stream has come.
    pub(crate) fn schema(&self) -> Option<SchemaRef> {
        self.decoder.schema()
    }

    /// The next batch of rows that has come, if one has. It is counted
    /// until the next is asked for, and as much again: a step of the plan
    /// takes one batch at a time, and what it makes of it, which for the
    /// states of groups is as much again, it counts when it is done.
    pub(crate) fn next(&mut self) -> Option<RecordBatch> {
        let next = self.batches.pop_front();
        self.taken = next.as_ref().map_or(0, |(_, bytes)| *bytes);
        // What is there is counted, and not asked for.
        if let Some(room) = &self.room {
            room.resize(self.holds());
        }
        next.map(|(batch, _)| batch)
    }

    /// The batch that was taken last is let go of.
    fn done_with_the_last(&mut self) {
        if std::mem::take(&mut self.taken) > 0 {
            if let Some(room) = &self.room {
                room.resize(self.holds());
            }
        }
    }

    /// How many batches of rows have come and were not taken.
    fn waiting(&self) -> usize {
        self.batches.len()
    }

    /// What the reply's last frame says answering the part took, where it
    /// has come and says so.
    fn took(&self) -> Option<&Value> {
        self.ended.as_ref()?.get("stats")
    }

    /// How the part ended, the reply's body having ended. `Err` where the
    /// reply does not say: it was cut short, within a frame or before the
    /// last one; or where what it says is not what came: its Arrow stream
    /// has no end of its own, or it counts other rows than were read.
    pub(crate) fn end(&mut self) -> std::result::Result<Whole, String> {
        if !self.held.is_empty() {
            return Err(format!("the reply was cut short within a frame, {} bytes into it", self.held.len()));
        }
        let Some(ended) = &self.ended else { return Err("the reply was cut short: it does not say how the part ended".into()) };
        if let Some(error) = ended.get("error") {
            let said = |what: &Value| what.as_str().unwrap_or_default().to_string();
            return Ok(Whole::No { kind: ended.get("kind").map(said).unwrap_or_default(), error: said(error) });
        }
        self.decoder.finish().map_err(|err| format!("the reply says the part ended whole, and its Arrow stream has no end: {err}"))?;
        match ended.get("row_count").and_then(Value::as_u64) {
            Some(rows) if rows == self.rows => Ok(Whole::Yes),
            Some(rows) => Err(format!("the reply says the part has {rows} rows, and {} came", self.rows)),
            None => Err("the reply does not say how many rows the part has".into()),
        }
    }
}

/// A peer gave some of a part of a question and not all of it, and what
/// came of it was handed on: the question's failure. Or this reader could
/// not run a part in a peer's place. Either way the question is asked
/// again of this reader alone where nothing of its answer was given
/// ([`crate::Unanswered::Peer`]).
#[derive(Debug, Clone)]
pub(crate) struct Lost {
    /// The peer, as its address was said to this reader.
    pub(crate) from: String,
    /// Which part, of how many.
    pub(crate) part: usize,
    pub(crate) of: usize,
    pub(crate) why: String,
}

impl fmt::Display for Lost {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "part {} of {} of the question was asked of the reader at {} and was lost: {}", self.part, self.of, self.from, self.why)
    }
}

impl std::error::Error for Lost {}

/// Whether a question asked in parts that failed for `err` is asked again
/// of this reader alone, where nothing of its answer was given. A part was
/// lost ([`Lost`]), wherever that is among the causes. Or the question may
/// hold no more, or a step of it was refused what it was to make
/// ([`crate::asked::Refused::Memory`]): put together from parts it holds
/// what each of them sent, which one reader's plan does not, so whether it
/// is more than this reader has room for is told by the reader alone, as it
/// is where there are no peers. An answer sent whole goes by the same,
/// which is [`crate::Unanswered::Memory`] there.
pub(crate) fn asked_again(err: &DataFusionError) -> bool {
    let causes = || std::iter::successors(Some(err as &(dyn std::error::Error + 'static)), |cause| cause.source());
    let no_room = |cause: &(dyn std::error::Error + 'static)| matches!(cause.downcast_ref(), Some(crate::asked::Refused::Memory(_)));
    causes().any(|cause| cause.is::<Lost>() || no_room(cause)) || matches!(err.find_root(), DataFusionError::ResourcesExhausted(_))
}

/// A part as it comes from a peer: its reply has begun, and has said the
/// terms the part was planned on and the words of its cut.
pub(crate) struct Coming {
    from: Arc<Peer>,
    asks: Arc<Asks>,
    pub(crate) part: usize,
    pub(crate) of: usize,
    reply: Opening,
    read: Read,
    /// The part's columns as the reply says them.
    pub(crate) schema: SchemaRef,
    pub(crate) terms: String,
    pub(crate) cut: String,
    /// The reply has ended, and says that the part ended whole.
    whole: bool,
    /// What the reply says the part took, from when it has ended whole
    /// until that is taken from here.
    took: Option<Value>,
}

impl Coming {
    /// The reply `reply` of the peer `from` to a request for part `part`
    /// of `of`, read as far as the first of its Arrow stream: the columns,
    /// and beside them the terms and the cut. `Err` says why there is no
    /// such beginning.
    async fn begun(from: Arc<Peer>, asks: Arc<Asks>, part: usize, of: usize, mut reply: Opening, mut read: Read) -> std::result::Result<Coming, NoPart> {
        let schema = loop {
            if let Some(schema) = read.schema() {
                break schema;
            }
            match reply.chunk().await? {
                Some(bytes) => read.take(&bytes)?,
                None => {
                    return Err(match read.end() {
                        Ok(Whole::No { kind, error }) => NoPart::said(200, &kind, format!("{error} ({kind})")),
                        Ok(Whole::Yes) => NoPart::peers("the reply ended before the part's columns came"),
                        Err(why) => NoPart::peers(why),
                    })
                }
            }
        };
        let beside = |key: &str| schema.metadata().get(key).cloned().ok_or_else(|| format!("the reply does not say {key} beside its columns"));
        let (terms, cut) = (beside(TERMS)?, beside(CUT)?);
        Ok(Coming { from, asks, part, of, reply, read, schema, terms, cut, whole: false, took: None })
    }

    /// The next batch of the part's rows, `None` once the part has ended
    /// whole. `Err` says why it did not. With `followed`, a batch is given
    /// once what follows it has come, another batch or the part's end: so
    /// the last batch of a part is given when the part is known to have
    /// ended whole, and a part that ends otherwise has given none of the
    /// rows that came last.
    async fn next(&mut self, followed: bool) -> std::result::Result<Option<RecordBatch>, NoPart> {
        self.read.done_with_the_last();
        loop {
            if self.read.waiting() > usize::from(followed && !self.whole) {
                return Ok(self.read.next());
            }
            if self.whole {
                return Ok(None);
            }
            match self.reply.chunk().await? {
                Some(bytes) => self.read.take(&bytes)?,
                None => match self.read.end()? {
                    Whole::Yes => {
                        self.whole = true;
                        self.took = Some(self.read.took().cloned().unwrap_or(Value::Null));
                    }
                    Whole::No { kind, error } => return Err(NoPart::said(200, &kind, format!("{error} ({kind})"))),
                },
            }
        }
    }
}

/// The part run by this reader, in the place of a peer that gave none of
/// it: the rows it gives where the question's plan is cut, as one stream,
/// run with what the answer's plan is run with.
pub(crate) type Here = Arc<dyn Fn(Arc<TaskContext>) -> Pin<Box<dyn Future<Output = Result<SendableRecordBatchStream>> + Send>> + Send + Sync>;

/// A part of a question that a peer answers, in the plan of the question's
/// answer: the rows of the peer's reply, as they come.
///
/// The reply puts every column as one that may be without a value, since
/// that is how a part is sent ([`crate::forms`]); the rows are handed on in
/// the columns of the asking reader's own part, which the plan above the
/// cut was made over, and are said to come in the order of the cut where
/// that is a sort, as the reader that sent them was held to its words.
///
/// A part that is lost before any of its rows was handed on is run by this
/// reader in the peer's place (`here`), and nothing of the question is lost
/// for it. One that is lost after is the question's failure ([`Lost`]):
/// its rows are in what was worked out above already.
pub(crate) struct PartExec {
    coming: Mutex<Option<Coming>>,
    said: String,
    /// The terms the part was planned on and the words of its cut, as its
    /// reply says them.
    pub(crate) terms: String,
    pub(crate) cut: String,
    here: Here,
    divided: Arc<Divided>,
    properties: Arc<PlanProperties>,
}

impl fmt::Debug for PartExec {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "PartExec({})", self.said)
    }
}

impl PartExec {
    /// `coming` in the columns `columns`, which are the asking reader's own
    /// part's where the plan is cut, and in the order `order` where the cut
    /// is a sort. Refused where the reply's columns are others, by name or
    /// by type, or are these in another order.
    pub(crate) fn new(coming: Coming, columns: SchemaRef, order: Option<&LexOrdering>, here: Here, divided: Arc<Divided>) -> Result<PartExec> {
        let said_of = |schema: &SchemaRef| -> Vec<String> { schema.fields().iter().map(|field| format!("{} {}", field.name(), field.data_type())).collect() };
        let (theirs, ours) = (said_of(&coming.schema), said_of(&columns));
        if theirs != ours {
            return Err(crate::shared::refused(format!("part {} gives other columns than its cut says: [{}] where the cut is of [{}]", coming.part, theirs.join(", "), ours.join(", "))));
        }
        let ordered = match order {
            Some(order) => EquivalenceProperties::new_with_orderings(columns, [order.clone()]),
            None => EquivalenceProperties::new(columns),
        };
        let properties = PlanProperties::new(ordered, Partitioning::UnknownPartitioning(1), EmissionType::Incremental, Boundedness::Bounded);
        let said = format!("part {} of {}, of the reader at {}", coming.part, coming.of, coming.from.said);
        let (terms, cut) = (coming.terms.clone(), coming.cut.clone());
        Ok(PartExec { coming: Mutex::new(Some(coming)), said, terms, cut, here, divided, properties: Arc::new(properties) })
    }
}

impl DisplayAs for PartExec {
    fn fmt_as(&self, _t: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        write!(f, "PartExec: {}", self.said)
    }
}

/// Where the reading of a part is.
enum Reading {
    /// Of the peer's reply, with whether a row of it was handed on.
    Theirs(Box<Coming>, bool),
    /// Of this reader's own running of the part.
    Ours(SendableRecordBatchStream),
}

impl ExecutionPlan for PartExec {
    fn name(&self) -> &str {
        "PartExec"
    }

    fn properties(&self) -> &Arc<PlanProperties> {
        &self.properties
    }

    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        Vec::new()
    }

    fn apply_expressions(&self, _f: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }

    fn with_new_children(self: Arc<Self>, children: Vec<Arc<dyn ExecutionPlan>>) -> Result<Arc<dyn ExecutionPlan>> {
        match children.is_empty() {
            true => Ok(self),
            false => Err(DataFusionError::Internal("PartExec has no input".to_string())),
        }
    }

    fn execute(&self, partition: usize, context: Arc<TaskContext>) -> Result<SendableRecordBatchStream> {
        if partition != 0 {
            return Err(DataFusionError::Internal(format!("PartExec has no stream {partition}")));
        }
        // A reply is read once: its bytes are gone when they are read.
        let Some(coming) = self.coming.lock().expect(HELD).take() else {
            return Err(DataFusionError::Internal(format!("{} was asked for twice", self.said)));
        };
        let (columns, here, divided) = (self.schema(), self.here.clone(), self.divided.clone());
        let rows = futures::stream::try_unfold(Reading::Theirs(Box::new(coming), false), move |reading| {
            let (columns, here, divided, context) = (columns.clone(), here.clone(), divided.clone(), context.clone());
            async move {
                use futures::StreamExt;
                let mut reading = reading;
                loop {
                    match reading {
                        Reading::Theirs(mut coming, handed) => {
                            let next = coming.next(divided.at_their_ends).await;
                            // What the part took is the question's from
                            // when its reply has ended whole, whether or
                            // not the plan asks for anything after the
                            // rows it is handed now.
                            if let Some(took) = coming.took.take() {
                                divided.told(&took);
                            }
                            match next {
                                Ok(Some(batch)) => {
                                    let batch = RecordBatch::try_new(columns.clone(), batch.columns().to_vec())?;
                                    return Ok(Some((batch, Reading::Theirs(coming, true))));
                                }
                                Ok(None) => return Ok::<_, DataFusionError>(None),
                                // The question may hold no more here:
                                // refused as a step of its plan is.
                                Err(why) if why.no_room => return Err(DataFusionError::ResourcesExhausted(why.why)),
                                Err(why) => {
                                    coming.asks.gave_none(&coming.from, &why);
                                    let why = why.why;
                                    let (asks, from, part, of) = (coming.asks.clone(), coming.from.said.clone(), coming.part, coming.of);
                                    // The reply is let go of, and with it
                                    // what the peer still does for the part.
                                    drop(coming);
                                    let lost = {
                                        let asks = asks.clone();
                                        move |why: String| {
                                            asks.counts.lost.fetch_add(1, Relaxed);
                                            DataFusionError::External(Box::new(Lost { from: from.clone(), part, of, why }))
                                        }
                                    };
                                    if handed {
                                        return Err(lost(format!("after some of its rows had come, {why}")));
                                    }
                                    // Lost with none of its rows handed on:
                                    // the part is run here. What stands in
                                    // the way of that is told as the loss,
                                    // so that the question is asked again
                                    // alone and says its own fault, if it
                                    // has one.
                                    asks.runs_here(&divided);
                                    let turn = divided.plans.lock().await;
                                    let ours = here(context.clone()).await;
                                    drop(turn);
                                    let ours = ours.map_err(|err| lost(format!("{why}; and this reader did not run the part in its place: {err}")))?;
                                    reading = Reading::Ours(ours);
                                }
                            }
                        }
                        Reading::Ours(mut ours) => {
                            return match ours.next().await {
                                Some(Ok(batch)) => Ok(Some((RecordBatch::try_new(columns.clone(), batch.columns().to_vec())?, Reading::Ours(ours)))),
                                Some(Err(err)) => Err(err),
                                None => Ok(None),
                            };
                        }
                    }
                }
            }
        });
        Ok(Box::pin(RecordBatchStreamAdapter::new(self.schema(), rows)))
    }
}

/// The name of a test's deployment: what it answers when it is looked up
/// and what answers at each of its addresses, both as the test sets them
/// while it runs.
#[cfg(test)]
#[derive(Clone, Default)]
pub(crate) struct Name {
    /// `None`: its lookup fails.
    answered: Arc<Mutex<Option<Vec<String>>>>,
    /// Set, its lookup does not answer at all.
    silent: Arc<AtomicBool>,
    reached: Arc<Mutex<BTreeMap<String, Client>>>,
}

#[cfg(test)]
impl Name {
    /// The name answers `addresses` from now on.
    pub(crate) fn answers(&self, addresses: &[&str]) {
        *self.answered.lock().unwrap() = Some(addresses.iter().map(|address| address.to_string()).collect());
    }

    /// Its lookup fails from now on.
    pub(crate) fn fails(&self) {
        *self.answered.lock().unwrap() = None;
    }

    /// Its lookup does not answer from now on, or does again.
    pub(crate) fn silent(&self, silent: bool) {
        self.silent.store(silent, Relaxed);
    }

    /// What answers at `address` from now on is what `client` reaches.
    pub(crate) fn at(&self, address: &str, client: Client) {
        self.reached.lock().unwrap().insert(address.to_string(), client);
    }

    /// Nothing answers at `address` from now on.
    pub(crate) fn gone(&self, address: &str) {
        self.reached.lock().unwrap().remove(address);
    }

    /// What a reader with the id of `peers` asks with, that looks its
    /// peers up by this name, asks every question in parts and leaves a
    /// peer that gave none out for `left_out`.
    pub(crate) fn asks(&self, peers: &Peers, left_out: Duration) -> Asks {
        let (answered, silent, reached) = (self.answered.clone(), self.silent.clone(), self.reached.clone());
        let lookup: Lookup = Arc::new(move || -> Pin<Box<dyn Future<Output = std::io::Result<Vec<String>>> + Send>> {
            let (answered, silent) = (answered.lock().unwrap().clone(), silent.load(Relaxed));
            Box::pin(async move {
                if silent {
                    std::future::pending::<()>().await;
                }
                answered.ok_or_else(|| std::io::Error::other("the name is not answered"))
            })
        });
        let reach: Reach = Arc::new(move |address: &str| -> anyhow::Result<Client> { reached.lock().unwrap().get(address).cloned().ok_or_else(|| anyhow::anyhow!("nothing answers at {address}")) });
        Asks::by("http://readers.test:7280".to_string(), lookup, reach, peers, 0, left_out)
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use arrow::array::{Int64Array, StringArray};
    use arrow::datatypes::{DataType, Field, Schema};
    use bytes::Bytes;
    use datafusion::execution::memory_pool::GreedyMemoryPool;
    use futures::StreamExt;
    use http_body_util::BodyExt;
    use hyper::body::Frame;
    use siglake_client::http::{Fault, Handed, Takes};

    use super::*;
    use crate::door::tests::a_peer;
    use crate::forms::{Form, Written};

    /// A part's reply as a reader writes one: its frames, each as it is
    /// handed to the wire, and the batches of rows it carries. Two batches
    /// of three rows, and the end that counts them.
    fn reply() -> (Vec<Bytes>, Vec<RecordBatch>) {
        reply_of(2)
    }

    /// What the reply of [`reply_of`] says its part took, as a question's
    /// reader sums it: what its plan left its scans to read, and the bytes
    /// it read.
    const TOOK: ([u64; 5], u64) = ([2, 5, 6, 700, 800], 90);

    /// The same of `batches` batches.
    fn reply_of(batches: i64) -> (Vec<Bytes>, Vec<RecordBatch>) {
        let beside = HashMap::from([(TERMS.to_string(), "the terms".to_string()), (CUT.to_string(), "the cut".to_string())]);
        let schema = Arc::new(Schema::new(vec![Field::new("service_name", DataType::Utf8, true), Field::new("n", DataType::Int64, true)]).with_metadata(beside));
        let batch = |from: i64| {
            let names: Vec<String> = (from..from + 3).map(|n| format!("svc-{n}")).collect();
            RecordBatch::try_new(schema.clone(), vec![Arc::new(StringArray::from(names)), Arc::new(Int64Array::from((from..from + 3).collect::<Vec<i64>>()))]).unwrap()
        };
        let batches: Vec<RecordBatch> = (0..batches).map(|nth| batch(3 * nth)).collect();
        let columns: Vec<String> = schema.fields().iter().map(|field| field.name().clone()).collect();
        let (mut written, first) = Written::begin(Form::Part, &columns, &schema).unwrap();
        let mut frames = vec![first];
        for batch in &batches {
            frames.push(written.rows(batch).unwrap());
        }
        let ([files, row_groups, rows, bytes, most], read) = TOOK;
        let took = json!({"elapsed_ms": 1, "planned": {"files": files, "row_groups": row_groups, "rows": rows, "bytes": bytes, "bytes_at_most": most, "keeps_few": true, "grouped": false}, "read_bytes": read});
        frames.push(written.end(3 * batches.len(), false, &took).unwrap());
        (frames, batches)
    }

    /// Room without end.
    fn unbounded() -> Arc<dyn MemoryPool> {
        Arc::new(datafusion::execution::memory_pool::UnboundedMemoryPool::default())
    }

    /// Every batch `read` has, in order.
    fn had(read: &mut Read) -> Vec<RecordBatch> {
        std::iter::from_fn(|| read.next()).collect()
    }

    #[test]
    fn a_parts_reply_is_read_however_its_bytes_arrive() {
        let (frames, batches) = reply();
        let whole: Vec<u8> = frames.iter().flat_map(|frame| frame.to_vec()).collect();
        // All at once, a byte at a time, and in pieces that end within a frame's head and within its bytes.
        for piece in [whole.len(), 1, 5, 9, 64, 1000] {
            let mut read = Read::new();
            assert!(read.schema().is_none());
            let mut came = Vec::new();
            for bytes in whole.chunks(piece) {
                read.take(bytes).unwrap_or_else(|why| panic!("in pieces of {piece}: {why}"));
                came.extend(had(&mut read));
            }
            let schema = read.schema().expect("the columns came");
            assert_eq!((schema.metadata().get(TERMS).map(String::as_str), schema.metadata().get(CUT).map(String::as_str)), (Some("the terms"), Some("the cut")));
            assert_eq!(came, batches, "in pieces of {piece}");
            assert_eq!(read.end(), Ok(Whole::Yes), "in pieces of {piece}");
        }
        // That its reader is there is said wherever among the others it comes, before the first and after
        // the last, and is nothing of the part.
        let there = crate::forms::frame_of_one_there();
        let whole: Vec<u8> = std::iter::once(&there).chain(frames.iter().flat_map(|frame| [frame, &there])).flat_map(|frame| frame.to_vec()).collect();
        for piece in [whole.len(), 1, 7] {
            let mut read = Read::new();
            whole.chunks(piece).for_each(|bytes| read.take(bytes).unwrap_or_else(|why| panic!("in pieces of {piece}: {why}")));
            assert_eq!((had(&mut read), read.end()), (batches.clone(), Ok(Whole::Yes)), "in pieces of {piece}");
        }
        // The columns are there when the first frame is, before any row.
        let mut read = Read::new();
        read.take(&frames[0]).unwrap();
        assert!(read.schema().is_some() && read.next().is_none());
    }

    /// The deployment's secret is not written out where the things that
    /// were made of it are.
    #[test]
    fn what_a_part_is_asked_with_is_not_shown_where_it_is_written_of() {
        let peers = Peers::of(THEIRS.as_bytes()).unwrap();
        let written = format!("{peers:?} {:?}", Asks::of(Vec::new(), &peers, 0, LEFT_OUT));
        assert!(written.contains("a secret") && !written.contains(THEIRS), "{written}");
    }

    /// A reader of the tests' deployment, whose reply to a part is what
    /// `answers` gives.
    fn answering(answers: Takes) -> Takes {
        a_peer(THEIRS.as_bytes(), "b", crate::shared::build(), answers)
    }

    #[test]
    fn a_reply_that_is_not_a_whole_part_is_told_from_one_that_is() {
        let (frames, _) = reply();
        let read_of = |bytes: &[u8]| {
            let mut read = Read::new();
            read.take(bytes).map(|()| read).map_err(|why| why.to_string())
        };
        let upto = |frames: &[Bytes]| -> Vec<u8> { frames.iter().flat_map(|frame| frame.to_vec()).collect() };
        let whole = upto(&frames);
        // Cut short before the frame that says how it ended, and within a frame.
        let short = read_of(&upto(&frames[..3])).unwrap().end().unwrap_err();
        assert!(short.contains("cut short: it does not say how the part ended"), "{short}");
        let within = read_of(&whole[..whole.len() - 3]).unwrap().end().unwrap_err();
        assert!(within.contains("cut short within a frame"), "{within}");
        // An end that counts other rows than came: a batch is missing.
        let fewer = [&frames[..2], &frames[3..]].concat();
        let miscounted = read_of(&upto(&fewer)).unwrap().end().unwrap_err();
        assert!(miscounted.contains("6 rows, and 3 came"), "{miscounted}");
        // And an end that counts none.
        let uncounted = [upto(&frames[..3]), Form::Part.last(r#"{"truncated":false,"stats":{}}"#).to_vec()].concat();
        let uncounted = read_of(&uncounted).unwrap().end().unwrap_err();
        assert!(uncounted.contains("does not say how many rows the part has"), "{uncounted}");
        // What went wrong, said by the reader that answered: no failure of the reply's.
        let wrong = [&frames[..2], &[Form::Part.last(r#"{"error":"the part ran out of room","kind":"memory"}"#)][..]].concat();
        assert_eq!(read_of(&upto(&wrong)).unwrap().end(), Ok(Whole::No { kind: "memory".into(), error: "the part ran out of room".into() }));
        // More after the end, in the same bytes or in the next; a frame of a kind that is not known; and one
        // that says it is longer than a frame is.
        let more = [whole.clone(), frames[1].to_vec()].concat();
        assert!(read_of(&more).unwrap_err().contains("after the one that says how the part ended"));
        let mut read = read_of(&whole).unwrap();
        assert!(read.take(b"x").unwrap_err().to_string().contains("more came after"));
        let mut unknown = whole.clone();
        unknown[0] = b'z';
        assert!(read_of(&unknown).unwrap_err().contains("of the kind 122, which is not known"));
        let mut long = vec![PART_ROWS];
        long.extend_from_slice(&(MOST_OF_A_FRAME + 1).to_le_bytes());
        assert!(read_of(&long).unwrap_err().contains("more than a frame has"));
        // A reply that says the part ended whole, and whose Arrow stream ends within a message: half of
        // the second batch's frame, in a frame of its own, and an end that counts the rows that came.
        let rows = &frames[2][FRAME_HEAD..];
        let mut half = vec![PART_ROWS];
        half.extend_from_slice(&((rows.len() / 2) as u64).to_le_bytes());
        half.extend_from_slice(&rows[..rows.len() / 2]);
        let unended = [upto(&frames[..2]), half, Form::Part.last(r#"{"row_count":3,"truncated":false,"stats":{}}"#).to_vec()].concat();
        let unended = read_of(&unended).unwrap().end().unwrap_err();
        assert!(unended.contains("its Arrow stream has no end"), "{unended}");
        // And what is no Arrow stream in a frame of rows.
        let mut nonsense = vec![PART_ROWS];
        nonsense.extend_from_slice(&16u64.to_le_bytes());
        nonsense.extend_from_slice(&[0xff, 0xff, 0xff, 0xff, 8, 0, 0, 0, 9, 9, 9, 9, 9, 9, 9, 9]);
        let mut read = Read::new();
        let told = read.take(&nonsense).err().map(|why| why.to_string()).or_else(|| read.end().err()).expect("no part");
        assert!(told.contains("Arrow stream") || told.contains("cut short"), "{told}");
    }

    /// What is held of a reply is the question's to hold: a frame from when
    /// it says how long it is, and each batch until it is taken.
    #[test]
    fn what_is_held_of_a_reply_is_counted_from_when_a_frame_says_how_long_it_is() {
        let at_most = |bytes: usize| -> Arc<dyn MemoryPool> { Arc::new(GreedyMemoryPool::new(bytes)) };
        let counted = |pool: &Arc<dyn MemoryPool>| Read::counted(MemoryConsumer::new("a reply").register(pool));
        let (frames, batches) = reply();
        // One that says it has 16 MiB, where there is room for one, before any of them came.
        let pool = at_most(1 << 20);
        let mut read = counted(&pool);
        let head = [&[PART_ROWS][..], &(16u64 << 20).to_le_bytes()].concat();
        assert!(matches!(read.take(&head), Err(NotTaken::NoRoom(DataFusionError::ResourcesExhausted(_)))));
        drop(read);
        assert_eq!(pool.reserved(), 0);
        // One there is room for: all of it from its head on, beside the batches that wait.
        let (mut read, sent) = (counted(&pool), frames.concat());
        let mut left = &sent[..];
        while !left.is_empty() {
            let (frame, after) = left.split_at(FRAME_HEAD + u64::from_le_bytes(left[1..FRAME_HEAD].try_into().unwrap()) as usize);
            left = after;
            let waiting: usize = read.batches.iter().map(|(_, bytes)| bytes).sum();
            read.take(&frame[..FRAME_HEAD]).unwrap();
            assert_eq!(pool.reserved(), waiting + frame.len());
            read.take(&frame[FRAME_HEAD..]).unwrap();
            assert_eq!(pool.reserved(), read.batches.iter().map(|(_, bytes)| bytes).sum::<usize>());
        }
        let bytes: Vec<usize> = read.batches.iter().map(|(_, bytes)| *bytes).collect();
        assert!(bytes.iter().all(|bytes| *bytes > 0));
        // One that was taken is counted twice until the next is asked for.
        for (nth, batch) in batches.iter().enumerate() {
            assert_eq!(read.next().as_ref(), Some(batch));
            assert_eq!(pool.reserved(), 2 * bytes[nth] + bytes[nth + 1..].iter().sum::<usize>());
        }
        read.done_with_the_last();
        assert_eq!((pool.reserved(), read.next()), (0, None));
        assert!(read.end().is_ok());
    }

    /// What a batch is to hold is counted before it is unpacked, by what
    /// its frame says of it: a short frame may hold a long batch, and one
    /// there is no room for is not unpacked.
    #[test]
    fn a_batch_is_counted_before_it_is_unpacked() {
        let schema = Arc::new(Schema::new(vec![Field::new("body", DataType::Utf8, true), Field::new("n", DataType::Int64, true)]));
        let rows = 4_096;
        // Texts that are packed to next to nothing, and numbers that are not packed.
        let text = "the same text in every row, which is packed well".repeat(20);
        let texts: StringArray = (0..rows).map(|_| Some(text.as_str())).collect();
        let mut state = 1u64;
        let numbers: Int64Array = (0..rows)
            .map(|_| {
                state = state.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1_442_695_040_888_963_407);
                Some((state ^ (state >> 29)) as i64)
            })
            .collect();
        let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(texts), Arc::new(numbers)]).unwrap();
        let (mut written, first) = Written::begin(Form::Part, &["body".into(), "n".into()], &schema).unwrap();
        let frame = written.rows(&batch).unwrap();
        let holds: usize = batch.columns().iter().map(|column| column.to_data().get_slice_memory_size().unwrap()).sum();
        let says = unpacked(&frame[FRAME_HEAD..]);
        assert!(frame.len() < holds / 20 && says.abs_diff(holds) < holds / 100, "{} bytes that say {says}, of {holds}", frame.len());
        // Of two messages, of one that is cut short, and of what is no message.
        assert_eq!(unpacked(&[&frame[FRAME_HEAD..], &frame[FRAME_HEAD..]].concat()), 2 * says);
        assert_eq!((unpacked(&frame[FRAME_HEAD..frame.len() - 1]), unpacked(&first[FRAME_HEAD..]), unpacked(b"no stream at all"), unpacked(&[])), (0, 0, 0, 0));
        // Room for what is packed and nearly all of its batch: it is refused, and nothing was unpacked.
        let both = frame.len() - FRAME_HEAD + says;
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(both - 1));
        let mut read = Read::counted(MemoryConsumer::new("a reply").register(&pool));
        read.take(&first).unwrap();
        assert!(matches!(read.take(&frame), Err(NotTaken::NoRoom(_))));
        assert_eq!((read.rows, read.batches.len()), (0, 0));
        // And for all of it: it is taken.
        let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(both));
        let mut read = Read::counted(MemoryConsumer::new("a reply").register(&pool));
        read.take(&first).unwrap();
        read.take(&frame).unwrap();
        assert_eq!(read.batches.front().map(|(batch, _)| batch), Some(&batch));
        // A frame that says less of a buffer than comes out of it is counted by what it says, and is not a
        // part's: no more is made of it than that.
        let long = (rows * text.len()) as u64;
        let at = frame.windows(8).rposition(|eight| eight == long.to_le_bytes()).expect("how long the texts are");
        let mut lies = frame.to_vec();
        lies[at..at + 8].copy_from_slice(&(long / 2).to_le_bytes());
        assert_eq!(unpacked(&lies[FRAME_HEAD..]), says - (long - long / 2) as usize);
        let mut read = Read::new();
        read.take(&first).unwrap();
        let refused = read.take(&lies).unwrap_err();
        assert!(matches!(&refused, NotTaken::Unread(why) if why.contains("its Arrow stream is not read")), "{refused}");
    }

    /// What takes a request in place of a connection and answers it with
    /// `frames` as a part's reply: the first `whole` of them, and then
    /// nothing more, cut short.
    fn replies(frames: Vec<Bytes>, whole: usize) -> Takes {
        answering(Arc::new(move |_request: hyper::Request<http_body_util::Full<Bytes>>| -> Pin<Box<dyn Future<Output = hyper::Response<Handed>> + Send>> {
            let frames = frames.clone();
            Box::pin(async move {
                let cut = (whole < frames.len()).then(|| Err(Fault::from("cut by the test")));
                let parts = frames.into_iter().take(whole).map(|frame| Ok(Frame::data(frame))).chain(cut);
                let body = http_body_util::StreamBody::new(futures::stream::iter(parts));
                hyper::Response::new(BodyExt::boxed_unsync(body))
            })
        }))
    }

    /// The readers of a test, who ask what `takes` answers.
    fn asks(takes: Takes) -> Arc<Asks> {
        let peers = Peers::of(THEIRS.as_bytes()).unwrap();
        Arc::new(Asks::of(vec![("a reader of the test".to_string(), Client::within(takes, None))], &peers, 0, Duration::from_secs(60)))
    }

    /// The part a peer of `asks` gives, in the plan of an answer: with
    /// `here` to run in its place, and how often that was called for.
    async fn part_of(asks: &Arc<Asks>, here: Vec<RecordBatch>) -> (std::result::Result<PartExec, String>, Arc<Divided>) {
        part_in(asks, here, None).await
    }

    /// The same, held to `columns` where they are given, and to the
    /// reply's own otherwise.
    async fn part_in(asks: &Arc<Asks>, here: Vec<RecordBatch>, columns: Option<SchemaRef>) -> (std::result::Result<PartExec, String>, Arc<Divided>) {
        part_as(asks, here, columns, false).await
    }

    /// The same, of a question whose parts give their rows at their ends
    /// where `at_their_ends`.
    async fn part_as(asks: &Arc<Asks>, here: Vec<RecordBatch>, columns: Option<SchemaRef>, at_their_ends: bool) -> (std::result::Result<PartExec, String>, Arc<Divided>) {
        let peer = asks.at_hand().remove(0);
        let asking = Asking { words: "select 1".into(), workspaces: None, until: None };
        let coming = asks.ask(&peer, &asking, 1, 2, 0, &BTreeMap::new(), &unbounded()).begun().await.map_err(|none| none.why);
        let divided = Arc::new(Divided::of(2, if at_their_ends { Kind::Sorted } else { Kind::States }, at_their_ends));
        let ran: Here = Arc::new(move |_task: Arc<TaskContext>| -> Pin<Box<dyn Future<Output = Result<SendableRecordBatchStream>> + Send>> {
            let here = here.clone();
            Box::pin(async move {
                let schema = here[0].schema();
                let rows: SendableRecordBatchStream = Box::pin(RecordBatchStreamAdapter::new(schema, futures::stream::iter(here.into_iter().map(Ok))));
                Ok(rows)
            })
        });
        let exec = coming.and_then(|coming| {
            let columns = columns.unwrap_or_else(|| Arc::new(Schema::new(coming.schema.fields().iter().map(|field| field.as_ref().clone().with_nullable(false)).collect::<Vec<Field>>())));
            PartExec::new(coming, columns, None, ran, divided.clone()).map_err(|refused| refused.to_string())
        });
        (exec, divided)
    }

    /// What `exec` gives: its batches, and the error it ended with.
    async fn given(exec: PartExec) -> (Vec<RecordBatch>, Option<DataFusionError>) {
        let mut stream = exec.execute(0, Arc::new(TaskContext::default())).unwrap();
        let (mut batches, mut ended) = (Vec::new(), None);
        while let Some(next) = stream.next().await {
            match next {
                Ok(batch) => batches.push(batch),
                Err(err) => ended = Some(err),
            }
        }
        (batches, ended)
    }

    /// The rows of `batches`, by their columns, whatever is said of the
    /// columns beside their values.
    fn lines(batches: &[RecordBatch]) -> Vec<Vec<arrow::array::ArrayRef>> {
        batches.iter().map(|batch| batch.columns().to_vec()).collect()
    }

    #[tokio::test]
    async fn a_part_that_comes_from_a_peer_is_its_rows_in_the_asking_readers_columns() {
        let (frames, batches) = reply();
        let asks = asks(replies(frames.clone(), frames.len()));
        let (exec, divided) = part_of(&asks, vec![batches[0].clone()]).await;
        let exec = exec.unwrap();
        assert_eq!((exec.terms.as_str(), exec.cut.as_str()), ("the terms", "the cut"));
        // In the asking reader's columns, which here may not be without a value as the reply's may.
        assert!(exec.schema().fields().iter().all(|field| !field.is_nullable()));
        let (gave, ended) = given(exec).await;
        assert!(ended.is_none(), "{ended:?}");
        assert_eq!(lines(&gave), lines(&batches));
        assert!(gave.iter().all(|batch| batch.schema().fields().iter().all(|field| !field.is_nullable())));
        // Nothing was run here, and the peer is asked the next question as well.
        assert_eq!((divided.here.load(Relaxed), asks.at_hand().len(), asks.asked()), (0, 1, [0; 4]));
    }

    /// What `divided` says of its peers' parts: how many of them are in
    /// the sums of what they took, and the sums.
    fn summed(divided: &Divided) -> (u64, ([u64; 5], u64)) {
        (divided.said()["summed"].as_u64().unwrap(), divided.took())
    }

    /// The next batch `stream` gives, by its columns.
    async fn next(stream: &mut SendableRecordBatchStream) -> Option<Vec<Vec<arrow::array::ArrayRef>>> {
        stream.next().await.map(|batch| lines(&[batch.unwrap()]))
    }

    #[tokio::test]
    async fn what_a_part_took_is_its_questions_from_when_its_reply_has_ended_whole() {
        let (frames, batches) = reply();
        let nothing = (0, ([0; 5], 0));
        // A part whose rows are handed on as they come says what it took when the plan has asked for
        // its end, and not before.
        let asks_whole = || asks(replies(frames.clone(), frames.len()));
        let (exec, divided) = part_of(&asks_whole(), batches.clone()).await;
        let mut stream = exec.unwrap().execute(0, Arc::new(TaskContext::default())).unwrap();
        for batch in &batches {
            assert_eq!((next(&mut stream).await, summed(&divided)), (Some(lines(std::slice::from_ref(batch))), nothing));
        }
        assert_eq!((next(&mut stream).await, summed(&divided)), (None, (1, TOOK)));
        // One that gives its rows at its end hands a batch on when what follows it has come: its
        // last batch with what it took, whether or not the plan asks for anything after those rows.
        let (exec, divided) = part_as(&asks_whole(), batches.clone(), None, true).await;
        let mut stream = exec.unwrap().execute(0, Arc::new(TaskContext::default())).unwrap();
        assert_eq!((next(&mut stream).await, summed(&divided)), (Some(lines(&batches[..1])), nothing));
        assert_eq!((next(&mut stream).await, summed(&divided)), (Some(lines(&batches[1..])), (1, TOOK)));
        assert_eq!((next(&mut stream).await, summed(&divided)), (None, (1, TOOK)));
        // And of one batch, which is all a part of a few rows has: handed on with what the part took.
        let (few, batch) = reply_of(1);
        let (exec, divided) = part_as(&asks(replies(few.clone(), few.len())), batch.clone(), None, true).await;
        let mut stream = exec.unwrap().execute(0, Arc::new(TaskContext::default())).unwrap();
        assert_eq!((next(&mut stream).await, summed(&divided)), (Some(lines(&batch)), (1, TOOK)));
        drop(stream);
        // Lost when its first rows had come and what follows them had not, it has handed none on: it
        // is run here, where a part whose rows are handed on as they come is the question's failure
        // then. What a part run here took is no peer's.
        let asks_short = asks(replies(frames.clone(), 2));
        let (exec, divided) = part_as(&asks_short, batches[1..].to_vec(), None, true).await;
        let (gave, ended) = given(exec.unwrap()).await;
        assert!(ended.is_none(), "{ended:?}");
        assert_eq!((lines(&gave), divided.here.load(Relaxed), summed(&divided), asks_short.asked()), (lines(&batches[1..]), 1, nothing, [0, 0, 1, 0]));
    }

    #[tokio::test]
    async fn a_part_lost_before_any_of_its_rows_was_handed_on_is_run_here_and_one_lost_after_is_the_questions_failure() {
        let (frames, batches) = reply();
        let here = vec![batches[1].clone()];
        // The reply ends after the columns: nothing of the part was handed on. This reader's own running
        // of the part is what the plan gives, and the peer is left out of the questions that follow.
        let asks_first = asks(replies(frames.clone(), 1));
        let (exec, divided) = part_of(&asks_first, here.clone()).await;
        let (gave, ended) = given(exec.unwrap()).await;
        assert!(ended.is_none(), "{ended:?}");
        assert_eq!((lines(&gave), divided.here.load(Relaxed), asks_first.at_hand().len(), asks_first.asked()), (lines(&here), 1, 0, [0, 0, 1, 0]));
        // It ends after its first rows, which were handed on: the question's failure, in words that
        // name the peer and the part, and nothing is run here.
        let asks_later = asks(replies(frames.clone(), 2));
        let (exec, divided) = part_of(&asks_later, here.clone()).await;
        let (gave, ended) = given(exec.unwrap()).await;
        let ended = ended.expect("a part that was lost");
        assert!(asked_again(&ended), "{ended}");
        let said = ended.to_string();
        assert!(said.contains("part 1 of 2") && said.contains("a reader of the test") && said.contains("after some of its rows had come"), "{said}");
        assert_eq!((lines(&gave), divided.here.load(Relaxed), asks_later.at_hand().len(), asks_later.asked()), (lines(&batches[..1]), 0, 0, [0, 0, 0, 1]));
        assert!(matches!(crate::Unanswered::of(ended), crate::Unanswered::Peer(_)));
        // And one whose reader says what went wrong before any row: run here as well. The peer is left
        // out for what it lacks, as the time it gives a part, and not for what is the question's: that it
        // needs more memory than one may hold, or a mistake of the asker's, which this reader finds in its
        // own running of the part.
        for (said, at_hand) in [
            (r#"{"error":"the part ran out of room","kind":"memory"}"#, 1),
            (r#"{"error":"the question was given up after 2000 ms","kind":"time"}"#, 0),
            (r#"{"error":"what is no number was to be one","kind":"question"}"#, 1),
        ] {
            let wrong = vec![frames[0].clone(), Form::Part.last(said)];
            let asks_wrong = asks(replies(wrong, 2));
            let (exec, divided) = part_of(&asks_wrong, here.clone()).await;
            let (gave, ended) = given(exec.unwrap()).await;
            assert!(ended.is_none(), "{said}: {ended:?}");
            assert_eq!((lines(&gave), divided.here.load(Relaxed), asks_wrong.at_hand().len()), (lines(&here), 1, at_hand), "{said}");
        }
    }

    /// What takes a request in place of a connection and answers it with
    /// the status `status` and `said`, as a reader that gives no part, and
    /// as something that is no reader.
    fn says(status: u16, said: &'static str) -> Takes {
        Arc::new(move |_request: hyper::Request<http_body_util::Full<Bytes>>| -> Pin<Box<dyn Future<Output = hyper::Response<Handed>> + Send>> {
            Box::pin(async move {
                let said = http_body_util::Full::new(Bytes::from_static(said.as_bytes()));
                hyper::Response::builder().status(status).header("content-type", "application/json").body(BodyExt::boxed_unsync(BodyExt::map_err(said, Fault::from))).unwrap()
            })
        })
    }

    #[tokio::test]
    async fn a_peer_is_left_out_for_what_it_lacks_and_not_for_a_mistake_of_the_askers() {
        let asking = Asking { words: "select 1".into(), workspaces: None, until: None };
        for (status, said, questions) in [
            // The question's own: this reader finds the same in its own part.
            (400, r#"{"error":"the question does not hold: no column of that name","kind":"question"}"#, true),
            // The peer's: refused, busy, out of the time it gives a part, away from its store, and what says no kind.
            (409, r#"{"error":"a part of the question was refused: of another build","kind":"part"}"#, false),
            (503, r#"{"error":"every place among the long questions is taken","kind":"long"}"#, false),
            (504, r#"{"error":"the question was given up after 2000 ms","kind":"time"}"#, false),
            // It holds more than a question may, there: the question's own as well.
            (507, r#"{"error":"the question needs more memory","kind":"memory"}"#, true),
            (503, r#"{"error":"the store did not answer","kind":"store"}"#, false),
            (400, "no words of a reader's", false),
            (400, r#"{"kind":7}"#, false),
        ] {
            let asks_it = asks(answering(says(status, said)));
            let peer = asks_it.at_hand().remove(0);
            let none = asks_it.ask(&peer, &asking, 1, 2, 0, &BTreeMap::new(), &unbounded()).begun().await.err().expect("no part");
            assert_eq!(none.why, format!("it replied {status}: {said}"));
            assert_eq!(none.lacks.is_the_questions(), questions, "{none}");
            asks_it.gave_none(&peer, &none);
            assert_eq!(asks_it.at_hand().len(), usize::from(questions), "{none}");
            // The same said by whatever answers in the place of a peer that has shown which it is, and not
            // sealed: that is no word of a peer's, and nothing is taken to be the question's for it.
            let (shows, stands_in) = (answering(says(status, said)), says(status, said));
            let asks_it = asks(Arc::new(move |request: hyper::Request<http_body_util::Full<Bytes>>| if request.method() == hyper::Method::GET { shows(request) } else { stands_in(request) }));
            let none = asks_it.ask(&asks_it.at_hand().remove(0), &asking, 1, 2, 0, &BTreeMap::new(), &unbounded()).begun().await.err().expect("no part");
            assert!(!none.lacks.is_the_questions() && none.why.starts_with(&format!("it replied {status}: \"")), "{none}");
        }
        // And so of a reply that began as a part's and says what went wrong where its rows would be.
        let (frames, _) = reply();
        for (kind, questions) in [("question", true), ("memory", true), ("failed", false)] {
            let wrong = vec![Form::Part.last(&format!(r#"{{"error":"said in the place of the columns","kind":"{kind}"}}"#))];
            let asks = asks(replies(wrong, 1));
            let peer = asks.at_hand().remove(0);
            let none = asks.ask(&peer, &asking, 1, 2, 0, &BTreeMap::new(), &unbounded()).begun().await.err().expect("no part");
            assert_eq!((none.why.as_str(), none.lacks.is_the_questions()), (format!("said in the place of the columns ({kind})").as_str(), questions));
        }
        // A reply cut short, which says nothing, is the peer's.
        let asks = asks(replies(frames, 0));
        let peer = asks.at_hand().remove(0);
        assert!(!asks.ask(&peer, &asking, 1, 2, 0, &BTreeMap::new(), &unbounded()).begun().await.err().expect("no part").lacks.is_the_questions());
    }

    /// A part there is no room for is not the peer's to answer for, and is
    /// not run here in its place: that would take more.
    #[tokio::test]
    async fn a_part_there_is_no_room_for_is_refused_as_a_step_of_the_plan_is() {
        let (frames, batches) = reply_of(9);
        let asking = Asking { words: "select 1".into(), workspaces: None, until: None };
        // Room for the beginning of the reply and not for all that waits, and for not even that.
        let (first, last): (usize, usize) = (frames[0].len(), batches.iter().map(get_record_batch_memory_size).sum());
        for (room, begins) in [(first + last / 2, true), (first / 2, false)] {
            // What follows the columns comes at once.
            let asks = asks(replies(vec![frames[0].clone(), frames[1..].concat().into()], 2));
            let peer = asks.at_hand().remove(0);
            let pool: Arc<dyn MemoryPool> = Arc::new(GreedyMemoryPool::new(room));
            let none = match asks.ask(&peer, &asking, 1, 2, 0, &BTreeMap::new(), &pool).begun().await {
                Err(none) => none,
                Ok(coming) => {
                    assert!(begins, "a reply of more than {room} bytes began");
                    let schema = Arc::new(Schema::new(coming.schema.fields().clone()));
                    let ran: Here = Arc::new(|_task: Arc<TaskContext>| -> Pin<Box<dyn Future<Output = Result<SendableRecordBatchStream>> + Send>> { Box::pin(async { panic!("run here") }) });
                    let exec = PartExec::new(coming, schema, None, ran, Arc::new(Divided::of(2, Kind::Sorted, true))).unwrap();
                    let (gave, ended) = given(exec).await;
                    let ended = ended.expect("a part of more than there is room for");
                    assert!(gave.is_empty() && matches!(ended.find_root(), DataFusionError::ResourcesExhausted(_)), "{ended}");
                    assert!(asked_again(&ended) && matches!(crate::Unanswered::of(ended), crate::Unanswered::Memory(_)));
                    assert_eq!((asks.at_hand().len(), asks.asked(), pool.reserved()), (1, [0; 4], 0));
                    continue;
                }
            };
            assert!(!begins && none.no_room, "{none}");
            asks.gave_none(&peer, &none);
            assert_eq!((asks.at_hand().len(), pool.reserved()), (1, 0));
        }
    }

    /// However many parts are lost at once as the answer is worked out,
    /// this reader makes the plan of one of them at a time, and runs them
    /// beside one another.
    #[tokio::test]
    async fn the_parts_run_in_the_place_of_peers_are_planned_one_after_another() {
        let (frames, batches) = reply();
        let asking = Asking { words: "select 1".into(), workspaces: None, until: None };
        // Each reply ends after its columns.
        let asks = asks(replies(frames, 1));
        let peer = asks.at_hand().remove(0);
        let divided = Arc::new(Divided::of(6, Kind::States, false));
        let (planning, most, run) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)), Arc::new(tokio::sync::Barrier::new(5)));
        let mut parts = Vec::new();
        for part in 1..6 {
            let coming = asks.ask(&peer, &asking, part, 6, 0, &BTreeMap::new(), &unbounded()).begun().await.unwrap();
            let (planning, most, run, batch) = (planning.clone(), most.clone(), run.clone(), batches[0].clone());
            let ran: Here = Arc::new(move |_task: Arc<TaskContext>| -> Pin<Box<dyn Future<Output = Result<SendableRecordBatchStream>> + Send>> {
                let (planning, most, run, batch) = (planning.clone(), most.clone(), run.clone(), batch.clone());
                Box::pin(async move {
                    most.fetch_max(planning.fetch_add(1, Relaxed) + 1, Relaxed);
                    for _ in 0..20 {
                        tokio::task::yield_now().await;
                    }
                    planning.fetch_sub(1, Relaxed);
                    // Its rows come when the others are being read as well.
                    let schema = batch.schema();
                    let rows = futures::stream::once(async move {
                        run.wait().await;
                        Ok(batch)
                    });
                    Ok(Box::pin(RecordBatchStreamAdapter::new(schema, rows)) as SendableRecordBatchStream)
                })
            });
            let columns = Arc::new(Schema::new(coming.schema.fields().clone()));
            parts.push(given(PartExec::new(coming, columns, None, ran, divided.clone()).unwrap()));
        }
        for (gave, ended) in futures::future::join_all(parts).await {
            assert!(ended.is_none() && lines(&gave) == lines(&batches[..1]), "{ended:?}");
        }
        assert_eq!((divided.here.load(Relaxed), most.load(Relaxed)), (5, 1));
    }

    /// What takes a request in place of a connection, and gives of a part's
    /// reply `frames`, each when `after` has gone by since the one before,
    /// and then nothing, without an end. Without `begins` nor does the
    /// reply begin.
    fn stops(frames: Vec<Bytes>, after: Duration, begins: bool) -> Takes {
        answering(Arc::new(move |_request: hyper::Request<http_body_util::Full<Bytes>>| -> Pin<Box<dyn Future<Output = hyper::Response<Handed>> + Send>> {
            let frames = frames.clone();
            Box::pin(async move {
                if !begins {
                    std::future::pending::<()>().await;
                }
                let coming = futures::stream::iter(frames).then(move |frame| async move {
                    tokio::time::sleep(after).await;
                    Ok::<_, Fault>(Frame::data(frame))
                });
                let body = http_body_util::StreamBody::new(coming.chain(futures::stream::pending()));
                hyper::Response::new(BodyExt::boxed_unsync(body))
            })
        }))
    }

    /// A peer of which nothing comes is waited for as long as one may be
    /// silent and no longer, wherever in the part's reply it falls silent:
    /// its part is lost then as any other is. One that says that it is there
    /// is waited for for as long as it says so.
    #[tokio::test(start_paused = true)]
    async fn a_part_is_lost_when_nothing_comes_of_its_peer_for_a_while() {
        // On the test's own clock, which goes on by itself: a part that is waited for without an end is seen.
        tokio::time::timeout(Duration::from_secs(3_600), nothing_comes_of_its_peer()).await.expect("no part is waited for without an end");
    }

    async fn nothing_comes_of_its_peer() {
        let silent = Duration::from_secs(3);
        let asks = |takes: Takes| {
            let peers = Peers::of(THEIRS.as_bytes()).unwrap();
            Arc::new(Asks::of(vec![("a reader of the test".to_string(), Client::within(takes, None))], &peers, 0, Duration::from_secs(60)).silent_for(Some(silent)))
        };
        let ((frames, batches), there) = (reply(), crate::forms::frame_of_one_there());
        let (soon, here) = (Duration::from_millis(500), vec![batches[1].clone()]);
        // One that does not say which reader it is, no reply at all, and one that began and says nothing:
        // there is no part to put in the plan.
        let nothing: Takes = Arc::new(|_| Box::pin(std::future::pending()));
        for says_nothing in [nothing, stops(Vec::new(), soon, false), stops(Vec::new(), soon, true)] {
            let (asks, began) = (asks(says_nothing), tokio::time::Instant::now());
            let why = part_of(&asks, here.clone()).await.0.unwrap_err();
            assert!(why.contains("nothing came of it for 3 s"), "{why}");
            assert_eq!(began.elapsed(), silent);
        }
        // One that says for a minute that it is there, and then has the columns, is waited for; and then for
        // its rows, until it says nothing for that long: the part is run here.
        let slow = [vec![there.clone(); 120], vec![frames[0].clone()], vec![there.clone(); 120]].concat();
        let (asked, began) = (asks(stops(slow, soon, true)), tokio::time::Instant::now());
        let (exec, divided) = part_of(&asked, here.clone()).await;
        assert_eq!(began.elapsed(), 121 * soon);
        let (gave, ended) = given(exec.unwrap()).await;
        assert!(ended.is_none(), "{ended:?}");
        assert_eq!((began.elapsed(), lines(&gave), divided.here.load(Relaxed)), (241 * soon + silent, lines(&here), 1));
        // It is counted for what it lacks, and asked for no other part.
        let counted = |asks: &Asks| -> Vec<(&str, u64)> { Lacks::ALL.iter().zip(asks.not_given()).filter(|(_, count)| *count > 0).map(|(lacks, count)| (lacks.name(), count)).collect() };
        assert_eq!((counted(&asked), asked.at_hand().len()), (vec![("silent", 1)], 0));
        // One that falls silent when some of its rows were handed on: the question's failure, as any part
        // lost then is, which is asked again of this reader alone.
        let (asked, began) = (asks(stops(frames[..2].to_vec(), soon, true)), tokio::time::Instant::now());
        let (gave, ended) = given(part_of(&asked, here).await.0.unwrap()).await;
        assert!(asked_again(&ended.expect("a part that was lost")) && lines(&gave) == lines(&batches[..1]));
        assert_eq!((began.elapsed(), counted(&asked)), (2 * soon + silent, vec![("silent", 1)]));
    }

    /// What `takes` gives, as it comes through somebody between the two
    /// readers: which reader it is at once, and of a part's reply the head
    /// when `head` has gone by and then a byte at a time, each `every` after
    /// the one before.
    fn drips(takes: Takes, head: Duration, every: Duration) -> Takes {
        Arc::new(move |request| {
            let (whose, coming) = (request.method() == hyper::Method::GET, takes(request));
            Box::pin(async move {
                let reply = coming.await;
                if whose {
                    return reply;
                }
                tokio::time::sleep(head).await;
                let (parts, body) = reply.into_parts();
                let bytes = http_body_util::BodyStream::new(body).flat_map(|frame| futures::stream::iter(frame.unwrap().into_data().unwrap_or_default().to_vec()));
                let slow = bytes.then(move |byte| async move {
                    tokio::time::sleep(every).await;
                    Ok::<_, Fault>(Frame::data(Bytes::from(vec![byte])))
                });
                hyper::Response::from_parts(parts, BodyExt::boxed_unsync(http_body_util::StreamBody::new(slow)))
            })
        })
    }

    /// Bytes are no word of a peer's until a piece that it sealed has come
    /// whole: somebody between the two readers who lets the true reply by a
    /// byte at a time, or begins a piece and never ends it, or gives a head
    /// and nothing after, keeps a part no longer than a peer that is silent.
    /// A peer whose pieces come slowly, each whole in that time, is waited
    /// for.
    #[tokio::test(start_paused = true)]
    async fn a_part_is_lost_when_no_whole_piece_comes_of_its_peer_for_a_while() {
        tokio::time::timeout(Duration::from_secs(3_600), no_whole_piece_comes()).await.expect("no part is waited for without an end");
    }

    async fn no_whole_piece_comes() {
        let (silent, soon, now) = (Duration::from_secs(3), Duration::from_millis(500), Duration::ZERO);
        let asks = |takes: Takes| {
            let peers = Peers::of(THEIRS.as_bytes()).unwrap();
            Arc::new(Asks::of(vec![("a reader of the test".to_string(), Client::within(takes, None))], &peers, 0, Duration::from_secs(60)).silent_for(Some(silent)))
        };
        let counted = |asks: &Asks| -> Vec<(&str, u64)> { Lacks::ALL.iter().zip(asks.not_given()).filter(|(_, count)| *count > 0).map(|(lacks, count)| (lacks.name(), count)).collect() };
        let ((frames, batches), there) = (reply(), crate::forms::frame_of_one_there());
        let here = vec![batches[1].clone()];
        // The first piece of the true reply, the columns, takes longer than that to come. So does one that is
        // made up and says that it is long; and a head that comes late is no word either.
        let whose = answering(says(200, "it begins"));
        let made: Takes = Arc::new(move |request| {
            let whose = whose(request);
            Box::pin(async move {
                let (parts, body) = whose.await.into_parts();
                let body = body.collect().await.unwrap().to_bytes();
                let long = [&200_000u32.to_le_bytes()[..], &[b'x'; 200_000]].concat();
                let body = if parts.headers.get(hyper::header::CONTENT_TYPE).is_some_and(|is| is == SEALED) { Bytes::from(long) } else { body };
                hyper::Response::from_parts(parts, http_body_util::Full::new(body).map_err(|never| match never {}).boxed_unsync())
            })
        });
        let whole = || stops(frames.clone(), now, true);
        for (name, takes) in [
            ("the true reply", drips(whole(), now, Duration::from_millis(20))),
            ("one never ended", drips(made, now, Duration::from_secs(2))),
            ("a late head", drips(whole(), silent - soon, Duration::from_millis(2))),
        ] {
            let (asks, began) = (asks(takes), tokio::time::Instant::now());
            let why = part_of(&asks, here.clone()).await.0.err().unwrap_or_else(|| panic!("{name}: there was a part"));
            assert!(why.contains("nothing came of it for 3 s"), "{name}: {why}");
            assert_eq!(began.elapsed(), silent, "{name}");
        }
        // It says that it is there, each time whole, and its columns come; then a piece of its rows does not:
        // the part is run here.
        let every = Duration::from_millis(5);
        let tag = 20;
        let took = |frames: &[Bytes]| every * frames.iter().map(|frame| frame.len() + tag).sum::<usize>() as u32;
        let long = Bytes::from([&there[..], &frames[1][..]].concat().repeat(4));
        assert!(took(&frames[..1]) < silent && took(&[there.clone()]) < silent && took(&[long.clone()]) > silent);
        let slow = [vec![there.clone(); 40], vec![frames[0].clone(), long]].concat();
        let before = took(&slow[..41]);
        let (asked, began) = (asks(drips(stops(slow, now, true), now, every)), tokio::time::Instant::now());
        let (exec, divided) = part_of(&asked, here.clone()).await;
        assert_eq!(began.elapsed(), before);
        let (gave, ended) = given(exec.unwrap()).await;
        assert!(ended.is_none() && before > silent, "{ended:?}");
        assert_eq!((began.elapsed(), lines(&gave), divided.here.load(Relaxed), counted(&asked)), (before + silent, lines(&here), 1, vec![("silent", 1)]));
        // And one whose every piece comes whole in the time is a part, however long all of them take.
        let slow = [vec![there; 40], frames.clone()].concat();
        let (asked, began) = (asks(drips(replies(slow.clone(), slow.len()), now, every)), tokio::time::Instant::now());
        let (exec, divided) = part_of(&asked, here).await;
        let (gave, ended) = given(exec.unwrap()).await;
        assert!(ended.is_none(), "{ended:?}");
        assert_eq!((began.elapsed(), lines(&gave), divided.here.load(Relaxed), counted(&asked)), (took(&slow), lines(&batches), 0, vec![]));
    }

    /// The time a peer may be silent is over while this reader's own
    /// threads are at other work: what the peer said meanwhile was taken by
    /// nobody, and it is not taken to have said nothing.
    #[tokio::test]
    async fn a_time_that_is_seen_to_be_over_late_is_counted_again() {
        let silent = Duration::from_millis(200);
        let (says, said) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            tokio::time::sleep(silent / 2).await;
            // Taken off the wire a few turns after a thread is free for it.
            for _ in 0..20 {
                tokio::task::yield_now().await;
            }
            says.send("something").unwrap();
        });
        // The one thread there is, kept past that time.
        tokio::spawn(async move { std::thread::sleep(2 * silent) });
        assert_eq!(heard(Some(silent), said).await.map(Result::unwrap), Ok("something"));
        assert_eq!(heard(Some(silent), std::future::pending::<()>()).await.unwrap_err().lacks, Lacks::Word);
    }

    /// A peer that this reader was started with the address of, and that
    /// was not reached or said nothing, is asked for no part until it has
    /// said, asked aside from any question, that it is there.
    #[tokio::test(start_paused = true)]
    async fn a_peer_that_was_gone_is_asked_for_parts_again_once_it_says_that_it_is_there() {
        let peers = Peers::of(THEIRS.as_bytes()).unwrap();
        let every = Duration::from_millis(5);
        for lacks in [Lacks::Word, Lacks::Reach] {
            // Not ready, silent, of another time, and there again, as the test says.
            let (state, asked) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
            let takes: Takes = {
                let (state, asked, there) = (state.clone(), asked.clone(), answering(says(500, "")));
                Arc::new(move |request: hyper::Request<http_body_util::Full<Bytes>>| -> Pin<Box<dyn Future<Output = hyper::Response<Handed>> + Send>> {
                    // Whether it answers parts, and not only which reader it is.
                    assert_eq!(request.uri().path_and_query().unwrap().as_str(), "/peer?parts");
                    asked.fetch_add(1, Relaxed);
                    match state.load(Relaxed) {
                        0 => says(503, "")(request),
                        1 => Box::pin(std::future::pending()),
                        2 => says(409, r#"{"kind": "part"}"#)(request),
                        _ => there(request),
                    }
                })
            };
            let asks = Arc::new(Asks::of(vec![("a reader of the test".to_string(), Client::within(takes, None))], &peers, 0, every));
            let peer = asks.at_hand().remove(0);
            // Two questions lose a part to it: it is asked after once at a time.
            asks.gave_none(&peer, &NoPart::of(lacks, "gone"));
            asks.gave_none(&peer, &NoPart::of(lacks, "gone"));
            std::thread::sleep(2 * every);
            for gone in [0, 1, 2] {
                state.store(gone, Relaxed);
                asked.store(0, Relaxed);
                tokio::time::sleep(Duration::from_secs(20)).await;
                // Every so often, and one that does not answer is waited for as long as any that says who it is.
                let most = Duration::from_secs(20).as_millis() / if gone == 1 { SAID_WITHIN } else { every }.as_millis();
                let asked = asked.load(Relaxed) as u128;
                assert!((most / 2..=most + 1).contains(&asked) && asks.at_hand().is_empty(), "{lacks:?}, {gone}: asked {asked} times");
            }
            state.store(3, Relaxed);
            tokio::time::sleep(Duration::from_secs(20)).await;
            assert_eq!(asks.at_hand().len(), 1, "{lacks:?}");
            // And is asked after no more.
            asked.store(0, Relaxed);
            tokio::time::sleep(Duration::from_secs(20)).await;
            assert_eq!(asked.load(Relaxed), 0);
        }
    }

    /// What a peer lacks is told of its kind, and the words beside it only
    /// where they are of a reader or a connection: nothing of a question is
    /// put in the log.
    #[test]
    fn what_a_peer_lacks_is_known_by_what_it_said() {
        for (status, kind, lacks) in [
            (400, "question", Lacks::Question),
            (507, "memory", Lacks::Memory),
            (503, "busy", Lacks::Place),
            (503, "long", Lacks::Place),
            (403, "part", Lacks::Secret),
            (409, "part", Lacks::Version),
            (200, "part", Lacks::Version),
            (504, "time", Lacks::Time),
            (404, "table", Lacks::Version),
            (403, "token", Lacks::Answer),
            (500, "", Lacks::Answer),
        ] {
            let none = NoPart::said(status, kind, "words of the question".to_string());
            assert_eq!(none.lacks, lacks, "{status} {kind}");
            assert!(kind != "table" || !none.why.contains("words of the question"), "{none}");
        }
        // What was not sealed is said by what does not show that it is a peer: a reader without the
        // secret, which does not know the path, or one with another; and no mistake of the question's.
        for (status, said, lacks) in [(404, "{\"kind\": \"path\"}", Lacks::Secret), (404, "none", Lacks::Secret), (403, "{\"kind\": \"part\"}", Lacks::Secret), (507, "{\"kind\": \"memory\"}", Lacks::Answer), (502, "a proxy's", Lacks::Answer)] {
            assert_eq!(NoPart::unsealed(status, said.as_bytes()).lacks, lacks, "{status} {said}");
        }
        // A request refused by its length, which the reader that refuses it says nothing of in its
        // log: refused, and why, in this one's.
        for (status, said, why) in [(413, "{\"kind\": \"size\"}", "--max-question-bytes"), (411, "{\"kind\": \"request\"}", "content-length")] {
            let none = NoPart::unsealed(status, said.as_bytes());
            assert!(none.lacks == Lacks::Version && none.why.contains(why) && none.why.contains(&status.to_string()), "{status}: {none:?}");
        }
        assert_eq!(Lacks::ALL.map(|lacks| Lacks::ALL[lacks as usize]), Lacks::ALL);
        assert_eq!(Lacks::ALL.map(Lacks::is_the_questions), std::array::from_fn(|nth| nth < 2));
        assert_eq!(Lacks::ALL.into_iter().filter(|lacks| !lacks.words_are_told()).collect::<Vec<_>>(), [Lacks::Question, Lacks::Memory, Lacks::Secret, Lacks::Time, Lacks::Answer]);
    }

    /// The log is told of a peer that gives no part, and why, once a minute:
    /// each reason by itself, and each peer.
    #[test]
    fn the_log_is_told_once_a_while_what_a_peer_lacks() {
        let peer = |said: &str| Peer::new(said.to_string(), String::new(), Client::within(says(200, ""), None));
        let (one, other, now) = (peer("one"), peer("other"), Instant::now());
        let after = |seconds: u64| now + Duration::from_secs(seconds);
        assert!(one.is_told_of(Lacks::Word, now) && !one.is_told_of(Lacks::Word, now) && !one.is_told_of(Lacks::Word, after(59)));
        assert!(one.is_told_of(Lacks::Secret, after(1)) && other.is_told_of(Lacks::Word, after(1)));
        assert!(one.is_told_of(Lacks::Word, after(60)) && !one.is_told_of(Lacks::Word, after(119)) && one.is_told_of(Lacks::Word, after(120)));
    }

    /// Every byte of the requests that came by `takes` and of its replies,
    /// a connection's as one, is put in what this gives with it; and each
    /// reply's body, of the requests of the method `of`, is first changed by
    /// `changes`.
    #[allow(clippy::type_complexity)]
    fn between(takes: Takes, of: hyper::Method, changes: impl Fn(Vec<u8>) -> Vec<u8> + Send + Sync + 'static) -> (Takes, Arc<Mutex<Vec<(hyper::Method, Vec<u8>, Vec<u8>)>>>) {
        let (passed, changes) = (Arc::new(Mutex::new(Vec::new())), Arc::new(changes));
        let (keeps, whole) = (passed.clone(), |body: Vec<u8>| BodyExt::boxed_unsync(BodyExt::map_err(http_body_util::Full::new(Bytes::from(body)), Fault::from)));
        let takes: Takes = Arc::new(move |request: hyper::Request<http_body_util::Full<Bytes>>| -> Pin<Box<dyn Future<Output = hyper::Response<Handed>> + Send>> {
            let (takes, keeps, changes, of) = (takes.clone(), keeps.clone(), changes.clone(), of.clone());
            Box::pin(async move {
                let (head, body) = request.into_parts();
                let body = body.collect().await.unwrap().to_bytes();
                let (method, sent) = (head.method.clone(), [format!("{head:?}").as_bytes(), &body[..]].concat());
                let (head, reply) = takes(hyper::Request::from_parts(head, http_body_util::Full::new(body))).await.into_parts();
                let reply = reply.collect().await.unwrap().to_bytes().to_vec();
                let reply = if method == of { changes(reply) } else { reply };
                keeps.lock().unwrap().push((method, sent, [format!("{head:?}").as_bytes(), &reply[..]].concat()));
                hyper::Response::from_parts(head, whole(reply))
            })
        });
        (takes, passed)
    }

    /// Whoever answers in a peer's place without the deployment's secret
    /// is told nothing but that a reader asks which reader it is: no word of
    /// a question, nothing of what its asker may read, and no secret.
    #[tokio::test]
    async fn nothing_is_said_to_what_does_not_show_that_it_is_a_peer() {
        let (some, build) = (["a-workspace".to_string()], crate::shared::build());
        let asking = Asking { words: "select words_of_the_question".into(), workspaces: Some(&some), until: None };
        let as_a_reader = json!({"id": "b", "build": build, "with": "00".repeat(56), "shows": "00".repeat(32)}).to_string();
        let strangers: [(&str, Takes); 4] = [
            ("says that it is a reader, and shows nothing", says(200, Box::leak(as_a_reader.into_boxed_str()))),
            ("says what a reader of old said", says(200, r#"{"id": "b", "build": "1"}"#)),
            ("answers whatever it is asked with rows", says(200, "rows")),
            ("is a reader of another deployment", a_peer(b"what the readers of another deployment were started with", "b", build, says(200, "rows"))),
        ];
        for (what, stranger) in strangers {
            let (takes, passed) = between(stranger, hyper::Method::PUT, |reply| reply);
            let asks = asks(takes);
            let none = asks.ask(&asks.at_hand().remove(0), &asking, 1, 2, 0, &BTreeMap::new(), &unbounded()).begun().await.err().expect("no part");
            assert_eq!(none.lacks, if what.contains("deployment") { Lacks::Answer } else { Lacks::Secret }, "{what}: {none}");
            let passed = passed.lock().unwrap();
            assert!(passed.len() == 1 && passed[0].0 == hyper::Method::GET, "{what}");
            let sent = String::from_utf8_lossy(&passed[0].1);
            for kept in [THEIRS, "words_of_the_question", "a-workspace"] {
                assert!(!sent.contains(kept), "{what}: {sent}");
            }
        }
    }

    /// Whoever carries what two readers say to each other reads none of it
    /// but that they speak, and changes none of it unseen: a part of which
    /// one byte was changed, anywhere, is no part.
    #[tokio::test]
    async fn what_is_between_two_readers_reads_nothing_and_changes_nothing_unseen() {
        let some = ["a-workspace".to_string()];
        let asking = Asking { words: "select words_of_the_question".into(), workspaces: Some(&some), until: None };
        let (frames, batches) = reply();
        let one = |asks: Arc<Asks>| {
            let asking = Asking { ..asking };
            async move {
                let mut coming = asks.ask(&asks.at_hand().remove(0), &asking, 1, 2, 0, &BTreeMap::new(), &unbounded()).begun().await?;
                let mut rows = Vec::new();
                while let Some(batch) = coming.next(false).await? {
                    rows.push(batch);
                }
                Ok::<_, NoPart>(rows)
            }
        };
        let (takes, passed) = between(replies(frames.clone(), frames.len()), hyper::Method::PUT, |reply| reply);
        assert_eq!(one(asks(takes)).await.map(|rows| lines(&rows)), Ok(lines(&batches)));
        let long = {
            let passed = passed.lock().unwrap();
            assert_eq!(passed.iter().map(|(method, ..)| method.as_str()).collect::<Vec<_>>(), ["GET", "POST"]);
            let all: Vec<u8> = passed.iter().flat_map(|(_, sent, came)| [&sent[..], &came[..]].concat()).collect();
            for kept in [THEIRS, "words_of_the_question", "a-workspace", "the terms", "service_name", "row_count"] {
                assert!(!all.windows(kept.len()).any(|bytes| bytes == kept.as_bytes()), "{kept}");
            }
            frames.iter().map(|frame| frame.len() + 20).sum::<usize>()
        };
        for at in (0..long).step_by(7) {
            let (takes, _) = between(replies(frames.clone(), frames.len()), hyper::Method::POST, move |mut reply| {
                reply[at] ^= 1;
                reply
            });
            let none = one(asks(takes)).await.expect_err("a part that was changed");
            // Told as what it is: but where a piece's length is what was changed, the reply may only seem to be cut short.
            let of_a_length = frames.iter().scan(0, |begins, frame| Some(std::mem::replace(begins, *begins + frame.len() + 20))).any(|begins| (begins..begins + 4).contains(&at));
            assert!(none.lacks == Lacks::Secret || of_a_length && none.lacks == Lacks::Answer, "byte {at}: {none}");
        }
        // Nor does it end sooner than its reader ended it.
        let (takes, _) = between(replies(frames.clone(), frames.len()), hyper::Method::POST, move |reply| reply[..long - frames[3].len() - 20].to_vec());
        assert!(one(asks(takes)).await.is_err());
    }

    #[tokio::test]
    async fn a_part_is_told_the_time_its_question_has_left_and_a_little_more() {
        let (frames, _) = reply();
        // What the peer was sent, as it arrived.
        let told: Arc<Mutex<Vec<Value>>> = Arc::default();
        let takes: Takes = {
            let told = told.clone();
            answering(Arc::new(move |request: hyper::Request<http_body_util::Full<Bytes>>| -> Pin<Box<dyn Future<Output = hyper::Response<Handed>> + Send>> {
                let (told, frames) = (told.clone(), frames.clone());
                Box::pin(async move {
                    let sent = request.into_body().collect().await.expect("a body that is whole").to_bytes();
                    told.lock().unwrap().push(serde_json::from_slice(&sent).unwrap());
                    let body = http_body_util::StreamBody::new(futures::stream::iter(frames.into_iter().map(|frame| Ok::<_, Fault>(Frame::data(frame)))));
                    hyper::Response::new(BodyExt::boxed_unsync(body))
                })
            }))
        };
        let asks = asks(takes);
        let peer = asks.at_hand().remove(0);
        let twenty = Duration::from_secs(20);
        // Twenty seconds left; none left, which is not no time at all for the part; and a question
        // with no time of its own, whose part is told none: its reader gives it its own.
        // And what its asker may read, as this reader held the question to it: every workspace, or some.
        let some = ["acme".to_string(), "other".to_string()];
        for (until, workspaces) in [(Some(tokio::time::Instant::now() + twenty), None), (Some(tokio::time::Instant::now()), Some(&some[..])), (None, Some(&some[..0]))] {
            assert!(asks.ask(&peer, &Asking { words: "select 1".into(), workspaces, until }, 1, 2, 0, &BTreeMap::new(), &unbounded()).begun().await.is_ok());
        }
        let told = told.lock().unwrap().clone();
        let more = PART_OVER.as_millis() as u64;
        let left = told[0]["timeout_ms"].as_u64().expect("a time");
        assert!(left > twenty.as_millis() as u64 && left <= twenty.as_millis() as u64 + more, "{}", told[0]);
        assert_eq!(told[1]["timeout_ms"].as_u64(), Some(more), "{}", told[1]);
        assert!(told[2].get("timeout_ms").is_none(), "{}", told[2]);
        assert_eq!([0, 1, 2].map(|nth| told[nth]["workspaces"].clone()), [Value::Null, json!(["acme", "other"]), json!([])]);
    }

    #[tokio::test]
    async fn a_reply_that_does_not_begin_as_a_part_gives_none() {
        let (frames, batches) = reply();
        // No reply of a part's kind: what a reader says that refuses one.
        let refuses = answering(says(409, r#"{"error":"a part of the question was refused: of another build","kind":"part"}"#));
        let (exec, _) = part_of(&asks(refuses), batches.clone()).await;
        let why = exec.unwrap_err();
        assert!(why.contains("it replied 409: ") && why.contains("of another build"), "{why}");
        // A reply that ends before its columns came, and one whose columns say no terms beside them.
        let (exec, _) = part_of(&asks(replies(frames.clone(), 0)), batches.clone()).await;
        assert!(exec.is_err());
        let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, true)]));
        let (_, bare) = Written::begin(Form::Part, &["n".to_string()], &schema).unwrap();
        let (exec, _) = part_of(&asks(replies(vec![bare], 1)), batches.clone()).await;
        let why = exec.unwrap_err();
        assert!(why.contains("does not say siglake.part.terms beside its columns"), "{why}");
        // And a part of other columns than the asking reader's own part has where its plan is cut: by
        // a name, or by a type. It is refused as a part cut elsewhere is.
        for other in [Field::new("service", DataType::Utf8, false), Field::new("service_name", DataType::LargeUtf8, false)] {
            let columns = Arc::new(Schema::new(vec![other, Field::new("n", DataType::Int64, false)]));
            let (exec, _) = part_in(&asks(replies(frames.clone(), frames.len())), batches.clone(), Some(columns)).await;
            let why = exec.unwrap_err();
            assert!(why.contains(crate::shared::REFUSED) && why.contains("part 1 gives other columns than its cut says"), "{why}");
        }
    }

    /// A part that was planned on the terms of the asking reader's own and
    /// has other columns, in their order, their names, their types or their
    /// number, is no fault of the peer's that gave it: it is counted of the
    /// question, the log is told of it once a while, and the peer is asked
    /// for its parts of the questions that follow. One that was planned on
    /// other terms is of a reader that is set otherwise, which is left out
    /// for a while.
    #[tokio::test]
    async fn a_peer_whose_part_does_not_fit_is_not_left_out() {
        let (frames, _) = reply();
        let field = |name: &str, of: DataType| Field::new(name, of, false);
        let (n, service) = (|| field("n", DataType::Int64), || field("service_name", DataType::Utf8));
        for (columns, terms, counted, at_hand) in [
            // In another order; one by a name that the question gives it, `service_name as service`; of another type; fewer.
            (vec![n(), service()], "the terms", "question", 1),
            (vec![field("service", DataType::Utf8), n()], "the terms", "question", 1),
            (vec![field("service_name", DataType::Int64), n()], "the terms", "question", 1),
            (vec![service()], "the terms", "question", 1),
            (vec![n(), service()], "other terms", "refused", 0),
            (vec![field("service", DataType::Utf8), n()], "other terms", "refused", 0),
        ] {
            let asks = asks(replies(frames.clone(), frames.len()));
            let peer = asks.at_hand().remove(0);
            let asking = Asking { words: "select 1".into(), workspaces: None, until: None };
            let coming = asks.ask(&peer, &asking, 1, 2, 0, &BTreeMap::new(), &unbounded()).begun().await.unwrap();
            let nobody: Here = Arc::new(|_task: Arc<TaskContext>| -> Pin<Box<dyn Future<Output = Result<SendableRecordBatchStream>> + Send>> { Box::pin(std::future::pending()) });
            let on_our_terms = coming.terms == terms;
            let why = NoPart::unfit(on_our_terms, PartExec::new(coming, Arc::new(Schema::new(columns)), None, nobody, Arc::new(Divided::of(2, Kind::Sorted, true))).unwrap_err());
            assert!(why.why.contains(crate::shared::REFUSED) && why.why.contains("part 1 gives other columns than its cut says"), "{}", why.why);
            asks.gave_none(&peer, &why);
            let given: Vec<(&str, u64)> = Lacks::ALL.iter().zip(asks.not_given()).filter(|(_, count)| *count > 0).map(|(lacks, count)| (lacks.name(), count)).collect();
            assert_eq!((given, asks.at_hand().len()), (vec![(counted, 1)], at_hand), "{}", why.why);
            assert!(!peer.is_told_of(why.lacks, Instant::now()), "the log was not told: {}", why.why);
        }
        // Of a mistake in a question's words the log is told nothing: every reader finds it, and its asker is answered so.
        let asks = asks(says(400, ""));
        let peer = asks.at_hand().remove(0);
        asks.gave_none(&peer, &NoPart::said(400, "question", "no such column".to_string()));
        assert!(asks.at_hand().len() == 1 && peer.is_told_of(Lacks::Question, Instant::now()));
    }

    /// The secret of the readers that a test's name answers.
    const THEIRS: &str = "what the readers of the tests were all started with";

    /// What answers at an address with the status `status` and `said`,
    /// whatever it is asked, and counts in `asked` how often it was.
    fn saying(status: u16, said: &str, asked: &Arc<AtomicUsize>) -> Client {
        let (said, asked) = (said.to_string(), asked.clone());
        let takes: Takes = Arc::new(move |_request: hyper::Request<http_body_util::Full<Bytes>>| -> Pin<Box<dyn Future<Output = hyper::Response<Handed>> + Send>> {
            asked.fetch_add(1, Relaxed);
            let said = http_body_util::Full::new(Bytes::from(said.clone()));
            Box::pin(async move { hyper::Response::builder().status(status).header("content-type", "application/json").body(BodyExt::boxed_unsync(BodyExt::map_err(said, Fault::from))).unwrap() })
        });
        Client::within(takes, None)
    }

    /// A reader of the id `id` and the build `build`, as far as a reader
    /// that looks its peers up knows one: it says which it is, and gives no
    /// part.
    fn a_reader(id: &str, build: &str, asked: &Arc<AtomicUsize>) -> Client {
        let (reader, asked) = (a_peer(THEIRS.as_bytes(), id, build, says(500, "")), asked.clone());
        let takes: Takes = Arc::new(move |request: hyper::Request<http_body_util::Full<Bytes>>| {
            asked.fetch_add(1, Relaxed);
            reader(request)
        });
        Client::within(takes, None)
    }

    /// The addresses of the peers a question asked now is asked of.
    fn said(asks: &Asks) -> Vec<String> {
        asks.at_hand().iter().map(|peer| peer.said.clone()).collect()
    }

    #[tokio::test(start_paused = true)]
    async fn the_peers_that_a_name_answers_are_the_readers_that_say_they_are() {
        let peers = Peers::of(THEIRS.as_bytes()).unwrap();
        let (name, build) = (Name::default(), crate::shared::build());
        let asks = name.asks(&peers, Duration::from_secs(60));
        let asked: Vec<Arc<AtomicUsize>> = (0..8).map(|_| Arc::default()).collect();
        let times = || asked.iter().map(|asked| asked.load(Relaxed)).collect::<Vec<usize>>();
        // Before its name was looked up the reader asks nobody.
        assert_eq!((said(&asks), asks.counted()), (Vec::new(), (0, 0)));
        // What the name answers: this reader; two others of its build, the second at an address of each
        // family; one of another build; one that is not ready; something that is no reader; and an
        // address at which nothing answers.
        name.at("10.0.0.1:7280", a_reader(peers.id(), build, &asked[0]));
        name.at("10.0.0.2:7280", a_reader("b", build, &asked[1]));
        name.at("10.0.0.3:7280", a_reader("c", build, &asked[2]));
        name.at("[fd00::3]:7280", a_reader("c", build, &asked[3]));
        name.at("10.0.0.4:7280", a_reader("d", "another build", &asked[4]));
        name.at("10.0.0.5:7280", saying(503, "reading the tables", &asked[5]));
        name.at("10.0.0.6:7280", saying(404, "not found", &asked[6]));
        name.answers(&["10.0.0.1:7280", "10.0.0.2:7280", "10.0.0.3:7280", "[fd00::3]:7280", "10.0.0.4:7280", "10.0.0.5:7280", "10.0.0.6:7280", "10.0.0.7:7280"]);
        asks.looked_up().await;
        assert_eq!((said(&asks), asks.counted()), (vec!["10.0.0.2:7280".to_string(), "10.0.0.3:7280".to_string()], (2, 0)));
        assert_eq!(times(), [1, 1, 1, 1, 1, 1, 1, 0]);
        // Looked up again: what said which reader it is is not asked again, and what is no peer is.
        asks.looked_up().await;
        assert_eq!((said(&asks).len(), times()), (2, vec![1, 1, 1, 1, 2, 2, 2, 0]));
        // The reader of another build is of this one now, the one that was not ready is ready, and
        // something answers at the last address, not in a reader's words.
        name.at("10.0.0.4:7280", a_reader("d", build, &asked[4]));
        name.at("10.0.0.5:7280", a_reader("e", build, &asked[5]));
        name.at("10.0.0.7:7280", saying(200, r#"{"id": 7}"#, &asked[7]));
        asks.looked_up().await;
        assert_eq!(said(&asks), ["10.0.0.2:7280", "10.0.0.3:7280", "10.0.0.4:7280", "10.0.0.5:7280"]);
        // The name answers fewer: a reader it no longer answers is asked no more, and the one with two
        // addresses is asked at the one it has left.
        name.answers(&["10.0.0.1:7280", "[fd00::3]:7280", "10.0.0.4:7280"]);
        asks.looked_up().await;
        assert_eq!(said(&asks), ["10.0.0.4:7280", "[fd00::3]:7280"]);
        // An answer that names this reader alone is taken at its word: it has no peers.
        name.answers(&["10.0.0.1:7280"]);
        asks.looked_up().await;
        assert_eq!((said(&asks), asks.counted()), (Vec::new(), (0, 0)));
        // This reader's own address said once which reader it is, and was not asked again.
        assert_eq!(asked[0].load(Relaxed), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn a_peer_that_a_name_answers_says_which_reader_it_is_again_after_it_gave_no_part() {
        let peers = Peers::of(THEIRS.as_bytes()).unwrap();
        let (name, build, asked) = (Name::default(), crate::shared::build(), Arc::new(AtomicUsize::new(0)));
        name.at("10.0.0.2:7280", a_reader("b", build, &asked));
        name.at("10.0.0.3:7280", a_reader("c", build, &asked));
        name.answers(&["10.0.0.2:7280", "10.0.0.3:7280"]);
        let (away, mistaken) = (NoPart::peers("it failed"), NoPart::said(400, "question", "no column of that name".to_string()));
        // Left out for no time at all, a peer is still asked for no part until it has said again which
        // reader it is: unless what stood in the way was the question's own.
        let asks = Arc::new(name.asks(&peers, Duration::ZERO));
        asks.looked_up().await;
        let b = asks.at_hand().remove(0);
        asks.gave_none(&b, &mistaken);
        assert_eq!(said(&asks).len(), 2);
        asks.gave_none(&b, &away);
        assert_eq!(said(&asks), ["10.0.0.3:7280"]);
        asks.looked_up().await;
        assert_eq!((said(&asks).len(), asked.load(Relaxed)), (2, 3));
        // It is the peer it was, with the time it is left out for, where that is a time.
        let asks = Arc::new(name.asks(&peers, Duration::from_secs(60)));
        asks.looked_up().await;
        let b = asks.at_hand().remove(0);
        asks.gave_none(&b, &away);
        asks.looked_up().await;
        assert_eq!(said(&asks), ["10.0.0.3:7280"]);
        // Another reader has come to its address: that one lacked nothing, and is asked.
        asks.gave_none(&b, &away);
        name.at("10.0.0.2:7280", a_reader("e", build, &asked));
        asks.looked_up().await;
        assert_eq!(said(&asks), ["10.0.0.2:7280", "10.0.0.3:7280"]);
        // Nothing answers at the other's address any more, which the name has not said yet: it gives
        // no part once, and is asked for none after.
        let c = asks.at_hand().remove(1);
        name.gone("10.0.0.3:7280");
        asks.gave_none(&c, &away);
        asks.looked_up().await;
        assert_eq!(said(&asks), ["10.0.0.2:7280"]);
        // A reader that was started with its peers' addresses asks one that was left out for no time
        // at once, as it did: it has nothing to look up, and the peer was there.
        let told = Arc::new(Asks::of(vec![("a reader of the test".to_string(), a_reader("b", build, &asked))], &peers, 0, Duration::ZERO));
        let b = told.at_hand().remove(0);
        told.gave_none(&b, &away);
        assert_eq!(told.at_hand().len(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn the_peers_of_a_names_last_answer_are_kept_for_a_while_when_its_lookups_fail() {
        let peers = Peers::of(THEIRS.as_bytes()).unwrap();
        let (name, build, asked) = (Name::default(), crate::shared::build(), Arc::new(AtomicUsize::new(0)));
        name.at("10.0.0.2:7280", a_reader("b", build, &asked));
        let asks = name.asks(&peers, Duration::from_secs(60));
        // The first lookup fails: the reader has no peers yet, and goes on.
        asks.looked_up().await;
        assert_eq!(asks.counted(), (0, 1));
        name.answers(&["10.0.0.2:7280"]);
        asks.looked_up().await;
        assert_eq!(asks.counted(), (1, 1));
        // The name is not answered: for a while that says nothing of the readers behind it.
        name.fails();
        asks.looked_up().await;
        tokio::time::advance(Duration::from_secs(29)).await;
        asks.looked_up().await;
        assert_eq!(asks.counted(), (1, 3));
        // Past that the reader asks nobody.
        tokio::time::advance(Duration::from_secs(1)).await;
        asks.looked_up().await;
        assert_eq!(asks.counted(), (0, 4));
        // A lookup that does not answer is waited for as long as a lookup is, and has failed then.
        name.silent(true);
        let began = tokio::time::Instant::now();
        asks.looked_up().await;
        assert_eq!(asks.counted(), (0, 5));
        assert!((Duration::from_secs(2)..Duration::from_millis(2100)).contains(&began.elapsed()), "{:?}", began.elapsed());
        // Answered again, the name's readers are asked again.
        name.silent(false);
        name.answers(&["10.0.0.2:7280"]);
        asks.looked_up().await;
        assert_eq!(asks.counted(), (1, 5));
        // An address that takes the asking and says nothing is waited for as long as an address is,
        // and is asked for no part.
        let silent: Takes = Arc::new(|_request: hyper::Request<http_body_util::Full<Bytes>>| -> Pin<Box<dyn Future<Output = hyper::Response<Handed>> + Send>> { Box::pin(std::future::pending::<hyper::Response<Handed>>()) });
        name.at("10.0.0.3:7280", Client::within(silent, None));
        name.answers(&["10.0.0.2:7280", "10.0.0.3:7280"]);
        let began = tokio::time::Instant::now();
        asks.looked_up().await;
        assert_eq!(said(&asks), ["10.0.0.2:7280"]);
        assert!((Duration::from_secs(2)..Duration::from_millis(2100)).contains(&began.elapsed()), "{:?}", began.elapsed());
    }

    #[tokio::test(start_paused = true)]
    async fn a_name_is_looked_up_when_its_reader_starts_and_every_five_seconds_after() {
        let peers = Peers::of(THEIRS.as_bytes()).unwrap();
        let (name, build, asked) = (Name::default(), crate::shared::build(), Arc::new(AtomicUsize::new(0)));
        name.at("10.0.0.2:7280", a_reader("b", build, &asked));
        name.at("10.0.0.3:7280", a_reader("c", build, &asked));
        name.answers(&["10.0.0.2:7280"]);
        let asks = Arc::new(name.asks(&peers, Duration::from_secs(60)));
        asks.looks_up();
        // At once: a reader that has just come up asks the others from its first question on.
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(said(&asks), ["10.0.0.2:7280"]);
        // And then every five seconds: a reader that came since is asked from the next lookup.
        name.answers(&["10.0.0.2:7280", "10.0.0.3:7280"]);
        tokio::time::sleep(Duration::from_millis(4800)).await;
        assert_eq!(said(&asks), ["10.0.0.2:7280"]);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert_eq!(said(&asks), ["10.0.0.2:7280", "10.0.0.3:7280"]);
        name.answers(&["10.0.0.3:7280"]);
        tokio::time::sleep(Duration::from_secs(5)).await;
        assert_eq!(said(&asks), ["10.0.0.3:7280"]);
    }

    #[test]
    fn a_question_is_asked_of_no_more_peers_than_it_has_parts_for_beside_its_readers_own() {
        let peers = Peers::of(THEIRS.as_bytes()).unwrap();
        let asked = Arc::new(AtomicUsize::new(0));
        let at_hand = |many: usize| Asks::of((0..many).map(|nth| (format!("reader {nth}"), saying(200, "", &asked))).collect(), &peers, 0, LEFT_OUT).at_hand().len();
        assert_eq!((at_hand(MOST_PARTS - 1), at_hand(MOST_PARTS + 2)), (MOST_PARTS - 1, MOST_PARTS - 1));
    }
}
