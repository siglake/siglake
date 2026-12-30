//! The HTTP endpoint.
//!
//! ```text
//! GET  /healthz       "ok", unless so many questions whose askers are gone
//!                     are still at work that the reader is to be started
//!                     again: 503 then, here and at /readyz
//! GET  /readyz        "ok" once each table's version and list of files are
//!                     read, which starts with the process, and with a
//!                     catalog, once it has answered; 503 until then.
//!                     Nothing of the files themselves has been read.
//! GET  /stats         what the process has done so far
//! GET  /metrics       for Prometheus: the questions under way, which is
//!                     what tells how loaded a reader is, those ended and
//!                     failed, how long they took, the store's requests,
//!                     the process's processor seconds and memory, and each
//!                     table's version, rows and files (with tokens, those
//!                     three to a token for every workspace: they name the
//!                     tables)
//! GET  /held          what is held of the tables' files, and what it is made of
//! GET  /heap          the places whose blocks hold the most, when started
//!                     with SIGLAKE_HEAP_SITES; /heap/allocator is the
//!                     allocator's own account of its pages
//! GET  /api/v1/tables   the tables a question may name
//! GET  /api/v1/tables/<name>  one of them, and how long it keeps its rows
//! GET  /api/v1/version  {"program", "version", "commit"}: which release answers
//! POST /api/v1/sql    {"query": "SELECT ..."}  ->  {"columns", "row_count", "truncated", "stats", "rows"}
//! POST /api/v1/explain  the same body  ->  the physical plan, as text
//! POST /api/v1/attributes  {"table": "..."}  ->  the keys of a table's attributes
//! POST /api/v1/attributes/values  {"table": "...", "key": "..."}  ->  the values under one
//! ```
//!
//! What the POST paths promise is written down in `docs/sql-endpoint.md`
//! and asked of a real table by `scripts/sql_contract_check.sh`. In short:
//!
//! A question reads: a statement that would make, change or set anything is
//! refused. Its body may say `max_rows` and `timeout_ms` to take less than
//! the server gives ([`Limits`]), and a key that is not known is refused.
//! Asked with `Accept: application/x-ndjson` the answer is sent a line at a
//! time as its rows are read, and the reader holds a batch of it and not
//! the whole. So it is sent as an Arrow stream, as CSV and as a Parquet
//! file, each asked for with `Accept` ([`crate::forms`]). A question
//! without an answer is told why in words and by a kind: `request`,
//! `question`, `table`, `token`, `size`, `busy`, `time`, `memory`, `failed`. In the
//! three forms that are not JSON, what goes wrong after the first rows
//! were sent has no place to be said: the reply ends short ([`Cut`]).
//!
//! With tokens ([`siglake::tokens`]) a question is answered only if it bears
//! one (`Authorization: Bearer <token>`) that may ask of every workspace
//! whose tables it names: 401 without a token the file names, 403 with one
//! that is not for them, and 403 for any question with one that may ask of
//! no workspace, as a token that may only send. What the reader says of
//! itself at length names its tables, and every workspace's: `/stats`,
//! `/held`, `/heap` and `/heap/allocator` are then for a token that may ask
//! of every workspace ([`OF_ITSELF`]), refused as a question is. `/readyz`,
//! `/metrics` and `/api/v1/version` are open either way: they are what
//! Kubernetes and Prometheus read, and which release it is.
//!
//! Requests are taken, refused and answered on threads of their own
//! ([`HTTP_THREADS`], named `siglake-http`), and what a question needs
//! worked out is worked out on the threads the server was started on. So a
//! question that has every one of those does not keep the reader from
//! saying that it is ready, what its figures are, or that it is busy.
//!
//! A question is ended when it has run as long as it may, and when its
//! asker has gone, which is when the connection it was asked on is closed:
//! before its first row as after it. The threads it is answered on say that
//! its time is over; if they have not [`LATE`] after, the threads that take
//! requests say it. What was begun for it is let go of at the end of its
//! turn on a thread ([`crate::paced`]), and it is counted as under way
//! until then.
//!
//! An asker need not take what it is sent. An answer sent in parts waits
//! for its asker, two parts ahead and no more, and its question's time runs
//! while it waits: when that is over the question is ended whether its
//! asker is taking anything or not, by a task of its own on the threads
//! that take requests ([`watched`]). The place it had among the questions
//! there may be at once, the memory it held and its scans are given back
//! then. What was made for the asker and why the answer ends wait for it
//! [`Limits::taken`] longer, and then the reader lets go of what it holds
//! of the reply. A connection of HTTP/1 is closed, which carries nothing
//! else meanwhile. One of HTTP/2 may carry other questions, and nothing
//! the reader has ends one stream of it whose asker gives it no room: the
//! stream stays, with what HTTP/2 had already taken of the reply for the
//! asker's window, and the connection is closed when every request on it
//! is such a one, or more of them are than [`MOST_UNTAKEN`]. Taken up
//! before that, the reply ends short as any does whose answer was not
//! whole. A connection of HTTP/2 is also asked whether its peer is there
//! ([`PING_EVERY`]), and closed when it is not. A question given no time
//! has no such end: it waits for its asker as long as the connection is
//! open.
//!
//! Told to end (SIGTERM), the server takes no more connections, sends the
//! answers that are under way, and ends: a reader holds nothing that is not
//! in the store, so one can be taken away at any time.
//!
//! A reader that was told it has peers ([`crate::shared::Peers`]) answers a
//! part of a question to another reader of its deployment, at a path that
//! is the readers' own ([`crate::shared::WHO`]) and in a request that is
//! sealed with what the deployment's secret makes ([`crate::door`]), as the
//! reply is: neither says anything to whoever has not the secret. A request
//! that does not show that its sender has it is refused (403 of the kind
//! `part`) before its body is taken in, and counted at `/metrics`
//! (`siglake_query_parts_refused_without_secret`). The parts it took up
//! as questions are counted there among its questions and by themselves
//! (`siglake_query_parts_for_peers`, `siglake_query_parts_refused`).
//!
//! The part is a question here as any is, but that it has a place among
//! the parts, and what its asker may read is what the reader that asks says
//! of it, which held the question to its token: its plan is held to that,
//! and what it holds is counted and refused as a question's is. It may run
//! as long as a question of this reader's may and a little
//! more ([`crate::shared::PART_OVER`]), or as long as its request says
//! where that is less: the reader that asked is the one to say that the
//! question's time is over. Its reply is in a form of its own
//! ([`Form::Part`]) whatever the request accepts, and a part this reader
//! does not answer as it was asked is refused with a status of its own,
//! 409 of the kind `part`, which is no failure of the reader's. None of
//! it is what the two POST paths promise an asker, which know nothing of
//! parts: what one reader says to another is theirs to change between
//! releases.

use std::convert::Infallible;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant, SystemTime};

use anyhow::Result;
use bytes::Bytes;
use datafusion::arrow::array::{Array, RecordBatch};
use datafusion::common::utils::memory::get_record_batch_memory_size;
use http_body_util::combinators::UnsyncBoxBody;
use http_body_util::{BodyExt, Full, StreamBody};
use hyper::body::{Frame, Incoming};
use hyper::service::service_fn;
use hyper::{Method, Request, Response, StatusCode};
use hyper_util::rt::{TokioExecutor, TokioIo, TokioTimer};
use hyper_util::server::conn::auto::Builder;
use hyper_util::server::graceful::GracefulShutdown;
use serde_json::json;
use siglake::allowed::{Allowed, Judged};
use siglake::tokens::{Denied, Right, Tokens};

use crate::door::{Sealing, Shut};
use crate::forms::{Form, Written};
use crate::provider::attributes;
use crate::values::{Value, Words};
use crate::{Engine, Unanswered, Within};

mod at_work;
mod listening;
pub mod mcp;
#[cfg(test)]
mod asks;
#[cfg(test)]
mod parts;

pub use at_work::Threads;

/// The seconds the buckets of `siglake_query_question_seconds` end at.
const WITHIN_SECS: [f64; 12] = [0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0];

/// How long a server told to end waits for the answers under way, and in
/// what is left of it for its threads to be over.
const LEAVE: Duration = Duration::from_secs(30);

/// How long after a question's time is over the threads that take requests
/// say so, if the threads it is answered on have not: those say it when it
/// is over, unless something has every one of them.
pub const LATE: Duration = Duration::from_millis(100);

/// How long what is left of a reply sent in parts waits for its asker once
/// its question's time is over, before it is let go of and the connection
/// closed ([`Limits::taken`]): one of HTTP/1 then, and one of HTTP/2 when
/// it carries nothing but such replies, as the module's own words say.
/// Nothing of the question is held meanwhile: the parts made and not
/// taken, three at the most.
pub const TAKEN: Duration = Duration::from_secs(30);

/// What the endpoint has been asked.
#[derive(Default)]
pub struct Served {
    /// Questions of the reader's own askers being answered now.
    under_way: AtomicU64,
    /// Parts of other readers' questions being answered now. They have
    /// places of their own ([`Limits::parts_at_once`]): one that has none
    /// is run by the reader that asked for it, and an asker that has none
    /// is told to come back.
    parts_under_way: AtomicU64,
    /// Questions that have ended, answered or not.
    ended: AtomicU64,
    failed: AtomicU64,
    /// Those of the failed that ran as long as a question may.
    out_of_time: AtomicU64,
    /// And those that needed more than questions may hold together.
    out_of_memory: AtomicU64,
    /// Questions told to come back, for as many being answered as may be
    /// at once, and those whose plan read of a workspace their token was
    /// not for: none of them is counted as ended.
    refused: AtomicU64,
    nanos: AtomicU64,
    /// Those that took no longer than each of [`WITHIN_SECS`].
    within: [AtomicU64; WITHIN_SECS.len()],
    /// The questions under way that read each workspace's tables: of
    /// every workspace that is held to so many at once and has any
    /// ([`Served::place`]). A workspace with none is not kept, so what is
    /// kept is bounded by the questions under way whatever names are
    /// asked for.
    placed: Mutex<std::collections::BTreeMap<String, u64>>,
    /// Questions told to come back for their workspace's limit.
    workspaces_refused: AtomicU64,
    /// Requests for a part of a question that did not bear the secret of
    /// this reader's deployment: none of them was begun as a question.
    parts_without_secret: AtomicU64,
    /// The parts of other readers' questions among the questions that
    /// have ended, answered or not.
    parts: AtomicU64,
    /// And among the questions told to come back or refused: a part this
    /// reader had no place for, one it does not answer as it was asked,
    /// one its asker's token is not for. The reader that asked runs each
    /// in its place.
    parts_refused: AtomicU64,
    /// What requests for parts hold that are coming, and are not opened.
    unopened: Unopened,
    /// What questions failed by, as the log has said it of late.
    failures: Failures,
}

/// The requests at the readers' own path that are coming or have come, and
/// were not opened yet ([`a_part`]): until one is, nothing says that a peer
/// sent it. So what they hold is bounded all together, and each has its
/// room before any of it is read.
#[derive(Default)]
struct Unopened {
    /// The bytes there is room taken for.
    bytes: AtomicU64,
    /// Those that were refused, by why: in the order of [`NotLetIn::ALL`].
    refused: [AtomicU64; NotLetIn::ALL.len()],
}

/// Why a request for a part was not read, or not to its end.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NotLetIn {
    /// It does not say how long it is, or is longer than one may be.
    Length,
    /// The others hold what there is room for.
    Room,
    /// It had not come when its time was over.
    Late,
    /// What it bears is good no longer, or was used ([`Shut::Over`]).
    Over,
    /// Its connection ended, or its body was not what it said, before all
    /// of it had come.
    Ended,
}

impl NotLetIn {
    const ALL: [NotLetIn; 5] = [NotLetIn::Length, NotLetIn::Room, NotLetIn::Late, NotLetIn::Over, NotLetIn::Ended];

    /// As `/metrics` names it.
    fn name(self) -> &'static str {
        match self {
            NotLetIn::Length => "length",
            NotLetIn::Room => "room",
            NotLetIn::Late => "late",
            NotLetIn::Over => "over",
            NotLetIn::Ended => "ended",
        }
    }
}

/// The room of one of them, given back when it is let go of.
struct RoomOfOne(Arc<Served>, u64);

impl Drop for RoomOfOne {
    fn drop(&mut self) {
        self.0.unopened.bytes.fetch_sub(self.1, Relaxed);
    }
}

/// What questions failed by that is no fault of theirs, as the log has it:
/// a file that is damaged is named there as it is to the asker. A question
/// that is asked again and again fails by the same each time, which is said
/// once in [`Failures::FOR`], and of more kinds than [`Failures::MOST`] in
/// that time no more is said.
#[derive(Default)]
struct Failures {
    said: Mutex<Vec<(Instant, String)>>,
}

impl Failures {
    const FOR: Duration = Duration::from_secs(60);
    const MOST: usize = 50;

    /// Whether the log is to say `why`, which is known at `now`.
    fn said(&self, why: &str, now: Instant) -> bool {
        let mut said = self.said.lock().unwrap_or_else(std::sync::PoisonError::into_inner);
        said.retain(|(at, _)| now.saturating_duration_since(*at) < Self::FOR);
        let news = said.len() < Self::MOST && said.iter().all(|(_, words)| words != why);
        if news {
            said.push((now, why.to_string()));
        }
        news
    }
}

/// Whether a question stands aside from those under way, as one does
/// while it waits for a place among the long questions
/// ([`Question::stands_aside`]), and whether it has been let go.
#[derive(Default)]
struct Standing {
    aside: bool,
    gone: bool,
}

/// A question's place among those of each workspace it reads that is held
/// to so many at once: given up when it is let go.
struct Places {
    served: Arc<Served>,
    workspaces: Vec<String>,
}

impl Drop for Places {
    fn drop(&mut self) {
        self.served.placed_now(&self.workspaces, false);
    }
}

/// A question with no place: its workspace has as many under way as it may.
#[derive(Debug)]
struct NoPlace {
    workspace: String,
    most: u64,
}

impl Served {
    /// A place for a question among those of each workspace it reads
    /// (`workspaces`, each once) that `held_to` holds to so many at once:
    /// all of them or none. `Ok(None)`: none of them is held to anything.
    /// `Err`: the first that has as many under way as it may, which is
    /// counted as having refused one.
    fn place(self: &Arc<Self>, workspaces: &[String], held_to: &siglake::limits::Limits) -> Result<Option<Places>, NoPlace> {
        let held: Vec<(&String, u64)> = workspaces.iter().filter_map(|workspace| Some((workspace, held_to.of(workspace).questions_at_once?))).collect();
        if held.is_empty() {
            return Ok(None);
        }
        let mut placed = self.placed.lock().expect("the workspaces' questions");
        for (workspace, most) in &held {
            if placed.get(*workspace).copied().unwrap_or(0) >= *most {
                self.workspaces_refused.fetch_add(1, Relaxed);
                return Err(NoPlace { workspace: (*workspace).clone(), most: *most });
            }
        }
        for (workspace, _) in &held {
            *placed.entry((*workspace).clone()).or_default() += 1;
        }
        Ok(Some(Places { served: self.clone(), workspaces: held.into_iter().map(|(workspace, _)| workspace.clone()).collect() }))
    }

    /// One more (`more`) or one fewer of each of `workspaces`' questions
    /// under way. A workspace left with none is kept no longer.
    fn placed_now(&self, workspaces: &[String], more: bool) {
        let mut placed = self.placed.lock().expect("the workspaces' questions");
        for workspace in workspaces {
            if more {
                *placed.entry(workspace.clone()).or_default() += 1;
            } else if let Some(under_way) = placed.get_mut(workspace) {
                *under_way = under_way.saturating_sub(1);
                if *under_way == 0 {
                    placed.remove(workspace);
                }
            }
        }
    }

    /// The count of those under way that a question is in: the parts', or
    /// that of the reader's own askers.
    fn among(&self, part: bool) -> &AtomicU64 {
        if part { &self.parts_under_way } else { &self.under_way }
    }

    /// The questions being answered now, parts of others' among them.
    fn all_under_way(&self) -> u64 {
        self.under_way.load(Relaxed) + self.parts_under_way.load(Relaxed)
    }

    /// A question begun, unless `most` are under way already.
    fn begin(self: &Arc<Self>, most: Option<u64>) -> Option<Question> {
        self.begun(most, false)
    }

    /// The same of a part of another reader's question, among the parts.
    fn begin_part(self: &Arc<Self>, most: Option<u64>) -> Option<Question> {
        self.begun(most, true)
    }

    fn begun(self: &Arc<Self>, most: Option<u64>, part: bool) -> Option<Question> {
        let now = self.among(part).fetch_add(1, Relaxed) + 1;
        if most.is_some_and(|most| now > most) {
            self.among(part).fetch_sub(1, Relaxed);
            self.refused.fetch_add(1, Relaxed);
            return None;
        }
        Some(Question { served: self.clone(), part, began: Instant::now(), failed: true, refused: false, let_go: None, places: None, standing: Arc::default() })
    }

    /// Count why a question had no answer, where that is counted apart,
    /// and have the log say what failed it by no fault of its own. Of a
    /// task that ended without its result the log has the panic's words.
    fn count(&self, why: &Unanswered) {
        if let Unanswered::Failed(why) = why {
            let why = format!("{why:#}");
            if why != crate::TASK_ENDED && self.failures.said(&why, Instant::now()) {
                eprintln!("a question failed, by no fault of its own: {why}");
            }
        }
        match why {
            Unanswered::Time(_) => self.out_of_time.fetch_add(1, Relaxed),
            Unanswered::Memory(_) | Unanswered::Size(_) => self.out_of_memory.fetch_add(1, Relaxed),
            Unanswered::Question(_) | Unanswered::Table(_) | Unanswered::Failed(_) | Unanswered::Store(_) | Unanswered::Away(_) | Unanswered::NotFor | Unanswered::Busy(_) | Unanswered::Part(_) | Unanswered::Peer(_) => 0,
        };
    }
}

/// A question under way: counted as ended when it is let go, however that
/// comes about, and as failed unless it was said to have been answered.
/// One that was refused is counted as that and as nothing else. And a part
/// of another reader's question that that reader let go of is counted as
/// ended and not as failed ([`LetGo`]).
struct Question {
    served: Arc<Served>,
    /// Whether it is a part of another reader's question, which is counted
    /// under way among those.
    part: bool,
    began: Instant,
    failed: bool,
    refused: bool,
    /// Of a part of another reader's question: whether the reader that
    /// asked for it has let go of it ([`LetGo`]).
    let_go: Option<Arc<AtomicBool>>,
    /// Its place among its workspaces' questions, where they are held to
    /// so many at once: kept as long as the question is.
    places: Option<Places>,
    standing: Arc<Mutex<Standing>>,
}

impl Question {
    /// Said of the whole question, so that a task which says it holds the
    /// question itself and not a copy of what it sets.
    fn answered(&mut self) {
        self.failed = false;
    }

    /// The question may not be asked with its token, which its plan told
    /// ([`Unanswered::NotFor`]): refused, as it would have been before it
    /// began had its words told as much.
    fn refused(&mut self) {
        self.refused = true;
    }

    /// Says of what a question came to whether it was refused: for its
    /// token, or as a long question with no place, which is told to come
    /// back as one over the reader's own limit is and is no more a
    /// question that failed than that one, nor one whose wait is a time a
    /// question took. Or as a part of another reader's question that this
    /// reader does not answer as it was asked, which is that reader's to
    /// answer some other way and nothing that failed here.
    fn came_to<T>(&mut self, came_to: &Result<T, Unanswered>) {
        if matches!(came_to, Err(Unanswered::NotFor | Unanswered::Busy(_) | Unanswered::Part(_))) {
            self.refused();
        }
    }

    /// What takes the question out of those under way, the reader's and
    /// its workspaces', and puts it back: for the task that answers it
    /// ([`crate::lanes::ASIDE`]), which says when the question begins to
    /// wait for a place among the long ones and when it waits no more.
    /// So a question that waits there, and may yet be told to come back,
    /// holds no place another could be answered in. One that is then
    /// given its place is under way again beside whatever took the place
    /// it left: for that while the reader, and a workspace, may have more
    /// under way than they are held to, by no more than there are places
    /// for long questions.
    fn stands_aside(&self) -> Arc<dyn Fn(bool) + Send + Sync> {
        let (served, standing, part) = (self.served.clone(), self.standing.clone(), self.part);
        let workspaces = self.places.as_ref().map(|places| places.workspaces.clone()).unwrap_or_default();
        Arc::new(move |aside| {
            let mut standing = standing.lock().expect("a question's standing");
            if standing.gone || standing.aside == aside {
                return;
            }
            standing.aside = aside;
            match aside {
                true => served.among(part).fetch_sub(1, Relaxed),
                false => served.among(part).fetch_add(1, Relaxed),
            };
            served.placed_now(&workspaces, !aside);
        })
    }
}

impl Drop for Question {
    fn drop(&mut self) {
        let (served, took) = (&self.served, self.began.elapsed());
        // One let go of while it stood aside is out of the count already,
        // and out of its workspaces'.
        let aside = {
            let mut standing = self.standing.lock().expect("a question's standing");
            standing.gone = true;
            standing.aside
        };
        match (aside, &mut self.places) {
            (true, Some(places)) => places.workspaces.clear(),
            (true, None) => {}
            (false, _) => {
                served.among(self.part).fetch_sub(1, Relaxed);
            }
        }
        if self.refused {
            served.refused.fetch_add(1, Relaxed);
            served.parts_refused.fetch_add(u64::from(self.let_go.is_some()), Relaxed);
            return;
        }
        served.ended.fetch_add(1, Relaxed);
        served.parts.fetch_add(u64::from(self.let_go.is_some()), Relaxed);
        // A part that the reader which asked for it let go of is no
        // question this reader failed ([`LetGo`]).
        let let_go = self.let_go.as_ref().is_some_and(|let_go| let_go.load(Relaxed));
        if self.failed && !let_go {
            served.failed.fetch_add(1, Relaxed);
        }
        served.nanos.fetch_add(took.as_nanos() as u64, Relaxed);
        for (bound, count) in WITHIN_SECS.iter().zip(&served.within) {
            if took.as_secs_f64() <= *bound {
                count.fetch_add(1, Relaxed);
            }
        }
    }
}

/// Why a question has no answer, from the moment the reader knows it. The
/// reply to a question refused or failed waits for what the question held
/// to be given back, no later than the question's own time; and the
/// threads that take requests, which count that time from before the
/// question's work had a thread, may come to its end while the reply
/// waits. A failure already known is told as itself then, and not as a
/// question out of time. It is counted when it is known and once, whoever
/// tells it: also where the asker goes while the reply waits.
struct Known {
    /// Why, and whether how the question ended has been counted: under
    /// one lock, so that what is said when the question's time is over is
    /// what was counted, whichever of the two comes first by a moment.
    known: Mutex<(Option<Unanswered>, bool)>,
    /// What a test sees and holds of the telling.
    #[cfg(test)]
    telling: Arc<Telling>,
}

impl Known {
    #[cfg_attr(not(test), allow(unused_variables))]
    fn of(endpoint: &Endpoint) -> Arc<Known> {
        Arc::new(Known {
            known: Mutex::default(),
            #[cfg(test)]
            telling: endpoint.telling.clone(),
        })
    }

    fn known(&self) -> std::sync::MutexGuard<'_, (Option<Unanswered>, bool)> {
        self.known.lock().unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// `why` is known, by the question's own work: counted, and kept for
    /// whoever tells it. Not where the reader has let go of the question:
    /// what it yields after that is not counted ([`Known::count`]), and it
    /// is not kept either, or whoever says in the work's place that the
    /// time is over, on a thread of its own, would say and count a failure
    /// that no one asks any longer. It then says that the time is over,
    /// which is so.
    fn tell(&self, served: &Served, why: &Unanswered) {
        #[cfg(test)]
        {
            self.telling.told.fetch_add(1, Relaxed);
            self.telling.before.pass();
        }
        let mut known = self.known();
        if crate::held::left() {
            return;
        }
        Known::counted(&mut known.1, served, why);
        #[cfg(test)]
        self.telling.between.pass();
        known.0 = Some(why.again());
    }

    /// Count how the question ended, once. Nothing a question yields after
    /// the reader let go of it is counted: an asker that went away left a
    /// question that is refused whatever memory it asks for, and that is
    /// not a question out of memory.
    fn count(&self, served: &Served, why: &Unanswered) {
        Known::counted(&mut self.known().1, served, why);
    }

    fn counted(counted: &mut bool, served: &Served, why: &Unanswered) {
        if !crate::held::left() && !std::mem::replace(counted, true) {
            served.count(why);
        }
    }

    /// The question's time is over, and whoever says so in the place of
    /// the question's own work says this: what that work knew by then, or
    /// that the time is over. Counted as it is said, in the one look: a
    /// failure that is being told in this moment is waited for, and is
    /// neither said as one thing and counted as another, nor counted
    /// twice.
    fn at_its_time(&self, served: &Served, limit: Duration) -> Unanswered {
        let mut known = self.known();
        let why = known.0.take().unwrap_or(Unanswered::Time(limit));
        Known::counted(&mut known.1, served, &why);
        why
    }
}

/// What a test sees and holds of the telling of why questions have no
/// answer ([`Known::tell`]): how often one was told, and two gates that a
/// telling waits at while the test holds them shut, one before the failure
/// is counted and one between the count and the keeping.
#[cfg(test)]
#[derive(Default)]
struct Telling {
    told: AtomicU64,
    before: crate::held::Gate,
    between: crate::held::Gate,
}

/// A part of `whole` that was read a moment after it, as it is said beside
/// it: no more than the whole. The two are counted apart, and between the
/// two looks the part may have been counted more.
fn part_of<T: Ord>(whole: T, part: T) -> T {
    part.min(whole)
}

/// The lines of [`prometheus`] that name a table: each table the reader has
/// read, with its version, rows and files.
const NAMES_TABLES: [&str; 3] = ["siglake_query_table_version", "siglake_query_table_rows", "siglake_query_table_files"];

/// What Prometheus reads: a line a number, under `siglake_query_`. The
/// lines that name tables ([`NAMES_TABLES`]) are left out unless `tables`,
/// and a comment says that they are: a reader with tokens says them to a
/// token for every workspace, as it does what else it says of its tables
/// ([`OF_ITSELF`]). Those of parts answered for peers are said where it
/// `answers` them, and those of parts asked of them where it asks: a
/// reader told of no peer says what a reader without peers said before
/// there were any.
fn prometheus(engine: &Engine, served: &Served, tables: bool, answers: bool) -> String {
    use std::fmt::Write;
    let mut text = siglake::version::metric("siglake_query");
    questions(served, &mut text);
    if answers {
        answered_for_peers(served, &mut text);
        let _ = writeln!(text, "siglake_query_versions_for_parts_bytes {}", engine.versions_for_parts());
    }
    let ((user, sys), (gets, bytes)) = (siglake::metrics::cpu_seconds(), engine.reads.snapshot());
    let _ = writeln!(text, "siglake_query_cpu_user_s {user}");
    let _ = writeln!(text, "siglake_query_cpu_sys_s {sys}");
    let _ = writeln!(text, "siglake_query_rss_bytes {}", siglake::metrics::rss_bytes());
    let _ = writeln!(text, "siglake_query_store_requests {gets}");
    let _ = writeln!(text, "siglake_query_store_bytes {bytes}");
    // The readers this one asks for parts of its questions ([`crate::asking`]): how many a
    // question asked now would be asked of, and the lookups of their name that gave no
    // answer.
    if engine.asks_peers() {
        let (at_hand, lookups_failed) = engine.peers_counted();
        let _ = writeln!(text, "siglake_query_peers_at_hand {at_hand}");
        let _ = writeln!(text, "siglake_query_peers_lookups_failed {lookups_failed}");
        // And what it has asked of them: the questions it asked in parts, the parts of those
        // that it asked of peers, those of them it ran in the peer's place, and those that were
        // lost when some of their rows had been taken, each the failure of its question as it
        // was asked in parts.
        let [in_parts, asked, run_here, lost] = engine.parts_asked();
        let _ = writeln!(text, "siglake_query_questions_in_parts {in_parts}");
        let _ = writeln!(text, "siglake_query_parts_asked {asked}");
        let _ = writeln!(text, "siglake_query_parts_run_here {run_here}");
        let _ = writeln!(text, "siglake_query_parts_lost {lost}");
        for (why, parts) in engine.parts_not_given() {
            let _ = writeln!(text, "siglake_query_parts_not_given{{why=\"{why}\"}} {parts}");
        }
    }
    let _ = writeln!(text, "siglake_query_file_lists_passed_over {}", siglake::iceberg::lists_passed_over());
    let _ = writeln!(text, "siglake_query_catalog_locks_waited_out {}", siglake::catalog::locks_waited_out());
    let held = engine.questions_memory();
    let _ = writeln!(text, "siglake_query_questions_memory_bytes {held}");
    let _ = writeln!(text, "siglake_query_questions_memory_limit_bytes {}", engine.questions_memory_limit());
    let _ = writeln!(text, "siglake_query_questions_memory_peak_bytes {}", engine.questions_memory_peak());
    // Of what they hold, what questions the reader has let go of hold
    // still, and the waits there have been for it. The two are read a
    // moment apart, and what is said is a part of the whole: no more than
    // what was said to be held.
    let waited = engine.memory_waited();
    let _ = writeln!(text, "siglake_query_questions_memory_returning_bytes {}", part_of(held, engine.questions_memory_returning()));
    let _ = writeln!(text, "siglake_query_questions_memory_replies_waited {}", waited.replies);
    let _ = writeln!(text, "siglake_query_questions_memory_waited_s {}", waited.seconds);
    let _ = writeln!(text, "siglake_query_questions_memory_not_back {}", waited.not_back);
    let (full, refused) = engine.memory_full();
    let _ = writeln!(text, "siglake_query_memory_full_bytes {full}");
    let _ = writeln!(text, "siglake_query_memory_full_refusals {refused}");
    let (given_up, let_go) = engine.given_up();
    let _ = writeln!(text, "siglake_query_memory_full_given_up {given_up}");
    let _ = writeln!(text, "siglake_query_memory_full_let_go {let_go}");
    let _ = writeln!(text, "siglake_query_memory_steps_refused {}", engine.steps_refused());
    let (waiting, waited, begun_again) = engine.waits_for_memory();
    let _ = writeln!(text, "siglake_query_memory_waiting {waiting}\nsiglake_query_memory_waited {waited}\nsiglake_query_memory_begun_again {begun_again}");
    if let Some(scans) = engine.scans_memory() {
        let _ = writeln!(text, "siglake_query_scans_memory_bytes {}", scans.held);
        let _ = writeln!(text, "siglake_query_scans_memory_limit_bytes {}", scans.most);
        let _ = writeln!(text, "siglake_query_scans_memory_peak_bytes {}", scans.peak);
        let _ = writeln!(text, "siglake_query_scans_memory_free_bytes {}", scans.free);
        let _ = writeln!(text, "siglake_query_scans_waiting_row_groups {}", scans.waiting);
        let _ = writeln!(text, "siglake_query_scans_waited_row_groups {}", scans.waited.0);
        let _ = writeln!(text, "siglake_query_scans_waited_s {}", scans.waited.1);
        let _ = writeln!(text, "siglake_query_memory_high_bytes {}", scans.high);
        let _ = writeln!(text, "siglake_query_scans_eased_row_groups {}", scans.eased.0);
        let _ = writeln!(text, "siglake_query_scans_eased_s {}", scans.eased.1);
    }
    let lanes = engine.lanes();
    if lanes.settings.on() {
        use std::sync::atomic::Ordering::Relaxed;
        let counted = &lanes.counted;
        for why in crate::lanes::Why::ALL {
            let _ = writeln!(text, "siglake_query_long_questions{{by=\"{}\"}} {}", why.name(), counted.long_by[why as usize - 1].load(Relaxed));
        }
        let _ = writeln!(text, "siglake_query_long_questions_under_way {}", counted.long_under_way.load(Relaxed));
        let _ = writeln!(text, "siglake_query_long_questions_most {}", lanes.settings.at_once);
        let _ = writeln!(text, "siglake_query_long_questions_waited {}", counted.waited.load(Relaxed));
        let _ = writeln!(text, "siglake_query_long_questions_waited_s {}", counted.waited_ns.load(Relaxed) as f64 / 1e9);
        let _ = writeln!(text, "siglake_query_long_questions_refused {}", counted.refused.load(Relaxed));
        let _ = writeln!(text, "siglake_query_long_questions_over {}", counted.over.load(Relaxed));
        for (kind, name) in [(crate::lanes::SHORT, "short"), (crate::lanes::LONG, "long")] {
            let _ = writeln!(text, "siglake_query_store_bytes_by{{kind=\"{name}\"}} {}", counted.bytes[kind].load(Relaxed));
            let _ = writeln!(text, "siglake_query_store_paced_s_by{{kind=\"{name}\"}} {}", counted.pace_ns[kind].load(Relaxed) as f64 / 1e9);
        }
    }
    let _ = writeln!(text, "siglake_query_tables_read {}", u8::from(engine.tables_read()));
    let (most, found, let_go) = engine.tables_kept();
    let _ = writeln!(text, "siglake_query_tables_kept {found}");
    let _ = writeln!(text, "siglake_query_tables_kept_limit {most}");
    let _ = writeln!(text, "siglake_query_tables_let_go {let_go}");
    let (held, most) = engine.tables_kept_bytes();
    let _ = writeln!(text, "siglake_query_tables_kept_bytes {held}");
    let _ = writeln!(text, "siglake_query_tables_kept_bytes_limit {most}");
    if !tables {
        let _ = writeln!(text, "# {} are left out: they name tables, and this reader says them to a token for every workspace", NAMES_TABLES.join(", "));
        return text;
    }
    workspaces(served, &mut text);
    for (name, table) in engine.registry.all().iter().map(|kept| (&kept.name, &kept.table)) {
        let Some((version, rows, files)) = table.snapshot() else { continue };
        let name = label(name);
        let _ = writeln!(text, "siglake_query_table_version{{table=\"{name}\"}} {version}");
        let _ = writeln!(text, "siglake_query_table_rows{{table=\"{name}\"}} {rows}");
        let _ = writeln!(text, "siglake_query_table_files{{table=\"{name}\"}} {files}");
    }
    text
}

/// `name` as a label's value is written.
fn label(name: &str) -> String {
    name.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', "\\n")
}

/// The lines that name workspaces: the questions under way of each that
/// is held to so many at once and has any. Said with the lines that name
/// tables, and to whom those are said.
fn workspaces(served: &Served, text: &mut String) {
    use std::fmt::Write;
    for (workspace, under_way) in served.placed.lock().expect("the workspaces' questions").iter() {
        let _ = writeln!(text, "siglake_query_workspace_questions_under_way{{workspace=\"{}\"}} {under_way}", label(workspace));
    }
}

/// The limits a reader holds its workspaces' questions to: those of the
/// file it is `given`, which has to be there and to parse; or else those
/// of the file its environment names (`named`). That name is a server's
/// first, and a reader may share a server's environment and not its
/// files: a file that is not there for the reader is said and left, and
/// no workspace is held to anything, as none was before a reader took any
/// limit. One that is there has to parse, as it has to for a server.
pub fn limits_taken(given: Option<&std::path::Path>, named: Option<std::path::PathBuf>) -> anyhow::Result<Option<Arc<siglake::limits::Limits>>> {
    if let Some(given) = given {
        return Ok(Some(Arc::new(siglake::limits::Limits::open(given)?)));
    }
    let Some(named) = named else { return Ok(None) };
    if let Err(err) = std::fs::File::open(&named) {
        eprintln!("the limits the environment names ({}, {}) cannot be read here ({err}): none are taken, and no workspace is held to so many questions at once", siglake::limits::LIMITS_ENV, named.display());
        return Ok(None);
    }
    Ok(Some(Arc::new(siglake::limits::Limits::open(&named)?)))
}

/// The lines about questions: under way, ended, failed, and how long they
/// took. Those told to come back are in `refused`: the ones over the
/// reader's own limit, the ones a token may not ask, and the long ones
/// with no place, which `siglake_query_long_questions_refused` counts
/// apart.
fn questions(served: &Served, text: &mut String) {
    use std::fmt::Write;
    // The buckets before the count of all, which each is counted after.
    let within: Vec<u64> = served.within.iter().map(|count| count.load(Relaxed)).collect();
    let (ended, failed, seconds) = (served.ended.load(Relaxed), served.failed.load(Relaxed), served.nanos.load(Relaxed) as f64 / 1e9);
    let _ = writeln!(text, "siglake_query_questions_under_way {}", served.all_under_way());
    let _ = writeln!(text, "siglake_query_questions {ended}");
    let _ = writeln!(text, "siglake_query_questions_failed {failed}");
    let _ = writeln!(text, "siglake_query_questions_out_of_time {}", served.out_of_time.load(Relaxed));
    let _ = writeln!(text, "siglake_query_questions_out_of_memory {}", served.out_of_memory.load(Relaxed));
    let _ = writeln!(text, "siglake_query_questions_refused {}", served.refused.load(Relaxed));
    let _ = writeln!(text, "siglake_query_workspace_questions_refused {}", served.workspaces_refused.load(Relaxed));
    let _ = writeln!(text, "# TYPE siglake_query_question_seconds histogram");
    for (bound, count) in WITHIN_SECS.iter().zip(within) {
        let _ = writeln!(text, "siglake_query_question_seconds_bucket{{le=\"{bound}\"}} {count}");
    }
    let _ = writeln!(text, "siglake_query_question_seconds_bucket{{le=\"+Inf\"}} {ended}");
    let _ = writeln!(text, "siglake_query_question_seconds_sum {seconds}");
    let _ = writeln!(text, "siglake_query_question_seconds_count {ended}");
}

/// The lines about parts of other readers' questions ([`crate::asking`]),
/// of a reader that answers them: those among its questions, each one of
/// the questions counted in [`questions`] as well, and the requests for
/// them that were not let in, which are counted nowhere else. A reader
/// that answers none has none of these lines.
fn answered_for_peers(served: &Served, text: &mut String) {
    use std::fmt::Write;
    let _ = writeln!(text, "siglake_query_parts_under_way {}", served.parts_under_way.load(Relaxed));
    let _ = writeln!(text, "siglake_query_parts_for_peers {}", served.parts.load(Relaxed));
    let _ = writeln!(text, "siglake_query_parts_refused {}", served.parts_refused.load(Relaxed));
    let _ = writeln!(text, "siglake_query_parts_refused_without_secret {}", served.parts_without_secret.load(Relaxed));
    let _ = writeln!(text, "siglake_query_peer_requests_bytes {}", served.unopened.bytes.load(Relaxed));
    for (why, count) in NotLetIn::ALL.iter().zip(&served.unopened.refused) {
        let _ = writeln!(text, "siglake_query_peer_requests_refused{{why=\"{}\"}} {}", why.name(), count.load(Relaxed));
    }
}

/// What a request of HTTP/1.0 for CSV or an Arrow stream is told (400, of
/// the kind `request`).
const NEEDS_HTTP_11: &str = "an answer as CSV or as an Arrow stream needs HTTP/1.1 or later: over HTTP/1.0 a reply sent in parts ends only where its connection does, and one that was cut short could not be told from a whole one. Ask over HTTP/1.1 (a proxy that speaks HTTP/1.0 upstream is to be set to 1.1), or for application/x-ndjson, which says its end in its last line, for application/vnd.apache.parquet, which has its footer, or for application/json";

/// A reply's body: sent whole, or a part at a time as the rows are read.
type Body = UnsyncBoxBody<Bytes, Cut>;

/// Why a reply ends short: its answer could not be finished after the
/// first of it was sent, in a form with no place to say so
/// ([`Form::says_what_went_wrong`]). The connection is closed without the
/// end HTTP gives a body, which is how the asker's client knows that what
/// it has is not the whole answer.
#[derive(Debug)]
pub struct Cut;

impl std::fmt::Display for Cut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the answer could not be finished after the first of it was sent")
    }
}

impl std::error::Error for Cut {}

fn reply(status: StatusCode, content_type: &str, body: String) -> Response<Body> {
    Response::builder().status(status).header("content-type", content_type).body(Full::new(Bytes::from(body)).map_err(|never| match never {}).boxed_unsync()).expect("a response")
}

/// A reply that is no answer: what went wrong in words, and which kind of
/// thing it was, which is what a program reads.
fn unanswered(status: StatusCode, kind: &str, why: impl std::fmt::Display) -> Response<Body> {
    reply(status, "application/json", no_answer(kind, why))
}

/// What a request bears in its header `name`, where it bears that header
/// once: one that bears it twice bears nothing there, whichever of the two
/// is what was looked for.
fn borne_once(headers: &hyper::HeaderMap, name: &str) -> Option<Vec<u8>> {
    let mut borne = headers.get_all(name).iter();
    match (borne.next(), borne.next()) {
        (Some(one), None) => Some(one.as_bytes().to_vec()),
        _ => None,
    }
}

fn no_answer(kind: &str, why: impl std::fmt::Display) -> String {
    json!({"error": why.to_string(), "kind": kind}).to_string()
}

/// The status and the kind a question without an answer is told.
fn told(why: &Unanswered) -> (StatusCode, &'static str) {
    match why {
        Unanswered::Question(_) => (StatusCode::BAD_REQUEST, "question"),
        Unanswered::Table(_) => (StatusCode::NOT_FOUND, "table"),
        Unanswered::Time(_) => (StatusCode::GATEWAY_TIMEOUT, "time"),
        // Not the 413 of a question that is too long: what was sent is not.
        Unanswered::Memory(_) | Unanswered::Size(_) => (StatusCode::INSUFFICIENT_STORAGE, "memory"),
        Unanswered::Failed(_) => (StatusCode::INTERNAL_SERVER_ERROR, "failed"),
        Unanswered::Store(_) => (StatusCode::SERVICE_UNAVAILABLE, "store"),
        Unanswered::Away(_) => (StatusCode::SERVICE_UNAVAILABLE, "catalog"),
        Unanswered::NotFor => (StatusCode::FORBIDDEN, "token"),
        Unanswered::Busy(_) => (StatusCode::SERVICE_UNAVAILABLE, "long"),
        Unanswered::Part(_) => (StatusCode::CONFLICT, "part"),
        // Its kind is what is told, in the last of a reply that had begun:
        // a question whose answer has not begun is asked again of this
        // reader alone, and its asker is told nothing of the part.
        Unanswered::Peer(_) => (StatusCode::SERVICE_UNAVAILABLE, "peer"),
    }
}

/// What a question without an answer is sent: one the catalog was away for
/// or the store failed is told when to ask again, as one too many is.
/// The reply when the task a request's work was given to ended without
/// its result, as one that panicked does: what it says of itself is the
/// panic's own words, which go to the reader's log, and the asker is told
/// in the reader's ([`crate::TASK_ENDED`]), as of a part of a question's
/// work that ended so.
fn task_ended(err: impl std::fmt::Display) -> Response<Body> {
    eprintln!("a request's work ended without its result, by a fault of the reader's own: {err}");
    unanswered(StatusCode::INTERNAL_SERVER_ERROR, "failed", crate::TASK_ENDED)
}

fn not_answered(why: Unanswered) -> Response<Body> {
    let (status, kind) = told(&why);
    let mut response = unanswered(status, kind, &why);
    if matches!(why, Unanswered::Away(_) | Unanswered::Store(_)) {
        response.headers_mut().insert("retry-after", hyper::header::HeaderValue::from_static("1"));
    }
    // A long question with no place: longer, for a long question ends
    // later, and not the same for each, so that those told together do
    // not come back together.
    if let Unanswered::Busy(full) = &why {
        let after = full.downcast_ref::<crate::lanes::Full>().map_or(5, |full| full.again_after);
        response.headers_mut().insert("retry-after", hyper::header::HeaderValue::from(after));
    }
    response
}

/// What is said to a question that may not be asked.
fn denied(denied: Denied) -> Response<Body> {
    match denied {
        Denied::NoToken => {
            let mut response = unanswered(StatusCode::UNAUTHORIZED, "token", "a token is needed: Authorization: Bearer <token>");
            response.headers_mut().insert("www-authenticate", hyper::header::HeaderValue::from_static("Bearer"));
            response
        }
        Denied::NotFor => unanswered(StatusCode::FORBIDDEN, "token", crate::NOT_FOR),
    }
}

/// What the reader says of itself that takes work to say: what every table
/// it has read holds in memory (`/held`), the places that hold the most of
/// the heap (`/heap`), the allocator's own figures (`/heap/allocator`). The
/// work is a walk through every table's file list, or through every block
/// that is remembered, and with many tables or a large heap it is long.
///
/// So it is done on a thread of its own: not on the two that take requests,
/// where it would keep the next request from being read and a question
/// from being told that its time is over, and not on those questions are
/// answered on, which may every one be taken when this is asked. And one
/// at a time: whoever asks meanwhile waits for a turn and holds no thread
/// by waiting, so that many who ask at once are one thread's work and not
/// a thread's each.
async fn diagnosed(endpoint: &Endpoint, content_type: &'static str, said: impl FnOnce() -> String + Send + 'static) -> Response<Body> {
    let Ok(turn) = endpoint.diagnosing.clone().acquire_owned().await else {
        return unanswered(StatusCode::INTERNAL_SERVER_ERROR, "failed", "the reader is ending");
    };
    #[cfg(test)]
    let takes = *endpoint.diagnosing_takes.lock().expect("a test's delay");
    let worked = tokio::task::spawn_blocking(move || {
        // The turn is this work's, to its end: not its asker's, who may go.
        let _turn = turn;
        #[cfg(test)]
        std::thread::sleep(takes);
        said()
    });
    match worked.await {
        Ok(said) => reply(StatusCode::OK, content_type, said),
        Err(_) => unanswered(StatusCode::INTERNAL_SERVER_ERROR, "failed", "what was asked could not be worked out"),
    }
}

/// The paths at which the reader says of itself what names its tables and
/// what they hold, whatever workspace they are of. With tokens these are
/// for one that may ask of every workspace (`"ask": ["*"]`), as whoever runs
/// the reader has.
const OF_ITSELF: [&str; 4] = ["/stats", "/held", "/heap", "/heap/allocator"];

/// Whether a request for one of [`OF_ITSELF`] may have it, and what it is
/// told if not: 401 without a token the file names, 403 with one that is
/// not for every workspace. With no tokens anyone may.
fn of_itself(tokens: Option<&Tokens>, authorization: Option<&[u8]>) -> Result<(), Response<Body>> {
    match tokens.map(|tokens| tokens.workspaces(authorization, Right::Ask)) {
        None => Ok(()),
        Some(Ok(may_ask_of)) if may_ask_of.iter().any(|workspace| workspace == "*") => Ok(()),
        Some(Ok(_)) => Err(unanswered(StatusCode::FORBIDDEN, "token", "the token is not for asking of every workspace, as what the reader says of itself is")),
        Some(Err(why)) => Err(denied(why)),
    }
}

/// What a question sent to the endpoint may take.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Limits {
    /// The most bytes of a request's body.
    pub question_bytes: usize,
    /// How long a question may run, to its last row. A question may ask
    /// for less (`timeout_ms`), not for more.
    pub time: Option<Duration>,
    /// The most rows of an answer sent whole, which the reader holds whole
    /// before it sends it. A question may ask for fewer (`max_rows`). An
    /// answer sent a line at a time has no most but the question's own.
    pub rows: Option<usize>,
    /// The most bytes of such an answer's rows, as they are written: a
    /// longer one is refused ([`Unanswered::Size`]).
    pub answer_bytes: Option<usize>,
    /// The most questions answered at once: one more is told to come back.
    pub at_once: Option<u64>,
    /// The most parts of other readers' questions answered at once, beside
    /// those questions and in none of their places: one more is not taken,
    /// and the reader that asked for it runs it itself.
    pub parts_at_once: Option<u64>,
    /// The most bytes that requests for parts may hold together which are
    /// coming and are not opened yet ([`PEER_REQUESTS_BYTES`]).
    pub peer_requests_bytes: Option<u64>,
    /// How long after a question's time is over its asker has to take what
    /// is left of a reply sent in parts ([`TAKEN`]).
    pub taken: Duration,
}

/// The most bytes of an answer's rows where it is sent whole and no other
/// most is told: 5 KiB for each of the 100,000 rows it may have, several
/// times what a row of logs or a span with all of its attributes is. Past
/// it an asker does better with a form sent as its rows are read: Chrome
/// and Node hold no longer a text than this. The reader holds an answer
/// twice while it makes the reply of it, so this is a gigabyte of its
/// memory.
pub const ANSWER_BYTES: usize = 512 << 20;

/// The most bytes of requests for parts that are coming and are not opened
/// yet, where no other most is told. A request is some thousand bytes, for the
/// words of its question and the versions of its tables: this is room for
/// two thousand of them at a time, and for fifty of the longest there may be.
pub const PEER_REQUESTS_BYTES: u64 = 64 << 20;

impl Default for Limits {
    fn default() -> Limits {
        Limits { question_bytes: 1 << 20, time: Some(Duration::from_secs(300)), rows: Some(100_000), answer_bytes: Some(ANSWER_BYTES), at_once: None, parts_at_once: None, peer_requests_bytes: Some(PEER_REQUESTS_BYTES), taken: TAKEN }
    }
}

/// What a request's body asks.
#[derive(Debug, PartialEq, Eq)]
struct Asked {
    query: String,
    /// What is asked of a table's attributes, where the request is for
    /// that: then `query` is its body as it came.
    attributes: Option<Arc<attributes::Asked>>,
    /// The values the question names as `$1`, `$2` ([`crate::values`]).
    values: Vec<Value>,
    within: Within,
    /// The part of the question it asks for, where it is another reader's
    /// asking for one ([`crate::shared::Sent`]).
    part: Option<crate::shared::Sent>,
}

impl Asked {
    /// Read the body of a request for the keys of a table's attributes, or
    /// for the `values` under one ([`attributes::Asked::read`]). Its time
    /// is no more than any question's.
    fn of_attributes(body: &[u8], limits: &Limits, values: bool) -> Result<Asked, String> {
        let (attributes, time) = attributes::Asked::read(body, values)?;
        let within = Within { time: least(limits.time, time), rows: None, bytes: limits.answer_bytes, workspaces: None };
        Ok(Asked { query: String::from_utf8_lossy(body).into_owned(), attributes: Some(Arc::new(attributes)), values: Vec::new(), within, part: None })
    }

    fn put(&self) -> crate::Put<'_> {
        self.attributes.as_ref().map_or(crate::Put::Sql(self.words()), crate::Put::Attributes)
    }
}

/// The workspaces named in `text`, a question in SQL or the body of a request
/// about a table's attributes ([`Asked::query`]): none, where it is neither.
fn workspaces_named(engine: &Engine, text: &str) -> Vec<String> {
    let of_attributes = |_| [true, false].into_iter().find_map(|values| attributes::Asked::read(text.as_bytes(), values).ok());
    match engine.workspaces_asked(text).map_err(of_attributes) {
        Ok(named) => named,
        Err(asked) => asked.map(|(asked, _)| crate::workspace_named(&asked.reference()).to_string()).into_iter().collect(),
    }
}

/// The lesser of what the server gives and what a question asks to have,
/// where either says one.
fn least<T: Ord>(ours: Option<T>, theirs: Option<T>) -> Option<T> {
    match (ours, theirs) {
        (Some(ours), Some(theirs)) => Some(ours.min(theirs)),
        (one, other) => one.or(other),
    }
}

impl Asked {
    fn words(&self) -> Words<'_> {
        Words { text: &self.query, values: &self.values }
    }
}

/// Read a request's body: `{"query": "..."}`, with `values` where the
/// question names some, and `max_rows` and `timeout_ms` when it is to take
/// less than it might. A key that is not known is refused, not passed over: a
/// limit misspelt is no limit.
///
/// A key said twice is read as the last of them, as the reading of JSON has
/// it.
fn asked(body: &[u8], limits: &Limits, streamed: bool) -> Result<Asked, String> {
    const SAID: &str = r#"the body must be {"query": "..."}, with "values", "max_rows" and "timeout_ms" if wanted"#;
    let body = match serde_json::from_slice::<serde_json::Value>(body) {
        Ok(serde_json::Value::Object(body)) => body,
        Ok(_) => return Err(SAID.into()),
        Err(why) => return Err(Value::unread(body, &why).unwrap_or_else(|| SAID.into())),
    };
    let (mut query, mut values, mut rows, mut time) = (None, Vec::new(), None, None);
    for (key, value) in body {
        match (key.as_str(), value) {
            ("query", serde_json::Value::String(sql)) => query = Some(sql),
            ("query", _) => return Err(SAID.into()),
            ("values", said) => values = Value::sent(said)?,
            ("max_rows", value) => rows = Some(value.as_u64().ok_or(r#""max_rows" must be a whole number, 0 or more"#)? as usize),
            ("timeout_ms", value) => time = Some(Duration::from_millis(value.as_u64().filter(|ms| *ms > 0).ok_or(r#""timeout_ms" must be a whole number above 0"#)?)),
            (other, _) => return Err(format!("the body has {other:?}, which is not known: {SAID}")),
        }
    }
    let Some(query) = query else { return Err(SAID.into()) };
    let (most_rows, bytes) = if streamed { (None, None) } else { (limits.rows, limits.answer_bytes) };
    Ok(Asked { query, attributes: None, values, within: Within { time: least(limits.time, time), rows: least(most_rows, rows), bytes, workspaces: None }, part: None })
}

/// Read what another reader of the deployment asked, once its request was
/// opened ([`crate::asking::Asks::ask`]): a part of a question. Every key
/// is said but `timeout_ms`, which is for a question that has a time, and
/// `values`, the values its words name, for one that names some: its
/// words (`query`), which part of it (`share`, [`crate::shared::Sent`]), and
/// the workspaces its asker may read (`workspaces`), `null` for every one. A
/// key that is not known is refused, and one said twice is read as the last
/// of them.
///
/// A part is cut at no count of rows: what it gives is put with the other
/// parts', and some of it is nothing. It may take a little longer than a
/// question of this reader's own: its question's reader says when the
/// question's time is over, and lets go of the part then
/// ([`crate::shared::PART_OVER`]).
fn part_asked(body: &[u8], limits: &Limits) -> Result<Asked, String> {
    const SAID: &str = r#"a part is asked for with {"query": "...", "share": {...}, "workspaces": [...] or null}, with "values" where the question names some and "timeout_ms" where it has a time"#;
    let Ok(serde_json::Value::Object(body)) = serde_json::from_slice::<serde_json::Value>(body) else { return Err(SAID.into()) };
    let (mut query, mut values, mut part, mut workspaces, mut time) = (None, Vec::new(), None, None, None);
    for (key, value) in body {
        match (key.as_str(), value) {
            ("query", serde_json::Value::String(sql)) => query = Some(sql),
            ("values", said) => values = Value::sent(said)?,
            ("share", value) => part = Some(crate::shared::Sent::of(&value)?),
            ("workspaces", serde_json::Value::Null) => workspaces = Some(None),
            ("workspaces", value) => workspaces = Some(Some(serde_json::from_value::<Vec<String>>(value).map_err(|_| SAID)?.into())),
            ("timeout_ms", value) => time = Some(Duration::from_millis(value.as_u64().filter(|ms| *ms > 0).ok_or(r#""timeout_ms" must be a whole number above 0"#)?)),
            (other, _) => return Err(format!("{other:?} is not known, or not said so: {SAID}")),
        }
    }
    let (Some(query), Some(part), Some(workspaces)) = (query, part, workspaces) else { return Err(SAID.into()) };
    let ours = limits.time.map(|ours| ours.saturating_add(crate::shared::PART_OVER));
    Ok(Asked { query, attributes: None, values, within: Within { time: least(ours, time), rows: None, bytes: None, workspaces }, part: Some(part) })
}

/// The most that is taken of a refused body to throw it away, and how long
/// that may take.
const DISCARDED: (usize, Duration) = (16 << 20, Duration::from_secs(2));

/// Take what is left of a body that is refused and throw it away, so that
/// the refusal reaches a sender who is still sending: a connection closed
/// on bytes not taken can lose the reply to them. Nothing of it is held.
async fn discard<B>(mut body: std::pin::Pin<&mut B>)
where
    B: hyper::body::Body<Data = Bytes>,
{
    let mut taken = 0usize;
    let _ = tokio::time::timeout(DISCARDED.1, async {
        while let Some(Ok(frame)) = body.frame().await {
            taken += frame.data_ref().map_or(0, Bytes::len);
            if taken > DISCARDED.0 {
                break;
            }
        }
    })
    .await;
}

/// A request's body, or `None` for one longer than `most` bytes, of which
/// no more than `most` are held.
async fn body_within<B>(body: B, most: usize) -> Result<Option<Bytes>, String>
where
    B: hyper::body::Body<Data = Bytes>,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    body_into(Vec::new(), body, most).await
}

/// The same, put into `read`, which is empty.
async fn body_into<B>(mut read: Vec<u8>, body: B, most: usize) -> Result<Option<Bytes>, String>
where
    B: hyper::body::Body<Data = Bytes>,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let mut body = std::pin::pin!(body);
    while let Some(frame) = body.frame().await {
        let frame = frame.map_err(|err| err.into().to_string())?;
        let Some(data) = frame.data_ref() else { continue };
        if read.len() + data.len() > most {
            discard(body).await;
            return Ok(None);
        }
        read.extend_from_slice(data);
    }
    Ok(Some(Bytes::from(read)))
}

/// What tells the question of a part that the reader which asked for the
/// part has let go of it: the request for it, when it is let go of before
/// the reply has begun, and from then on the reply, when it is let go of
/// before its end ([`Parts`]).
///
/// A reader that asks its peers lets go of a part as a matter of course:
/// where the plan of its own part shows the question to be its own, which
/// it finds while the others are planning theirs; where its answer is
/// whole before a part's reply is, as under a merge that keeps a few
/// rows; and where the question failed, or its asker went. None of these
/// is a question the reader of the part failed, and what became of the
/// question is counted by the reader it was asked of. So the part is
/// counted as ended, and not as failed ([`Question`]). A question that is
/// no part has no such reader behind it: its asker went without an answer,
/// and it is counted as failed, as before.
struct LetGo(Option<Arc<AtomicBool>>);

impl LetGo {
    /// The reply has begun, or is one that says why there is none: the
    /// request tells nothing from here on. What told is given to the
    /// reply, where there is one.
    fn begun(mut self) -> Option<Arc<AtomicBool>> {
        self.0.take()
    }
}

impl Drop for LetGo {
    fn drop(&mut self) {
        if let Some(let_go) = &self.0 {
            let_go.store(true, Relaxed);
        }
    }
}

/// Work begun for a request on the threads questions are answered on. It
/// is ended when it is let go of: so a request that is let go of, as one is
/// whose asker has gone, ends what was begun for it, at the end of its turn
/// on a thread.
struct Work<T>(tokio::task::JoinHandle<T>, Arc<crate::held::Leave>, Option<Left>);

/// What is told of a question that is still at work when its asker is gone.
type Left = (Arc<at_work::AtWork>, Arc<at_work::Asked>);

impl<T> Work<T> {
    /// `work` begun on `threads`, or on those of whoever asks.
    fn on<W>(threads: Option<&tokio::runtime::Handle>, work: W) -> Work<T>
    where
        W: Future<Output = T> + Send + 'static,
        T: Send + 'static,
    {
        let question = Arc::<crate::held::Leave>::default();
        let work = crate::held::leaving(question.clone(), work);
        let task = match threads {
            Some(threads) => threads.spawn(work),
            None => tokio::spawn(work),
        };
        Work(task, question, None)
    }

    /// What ends the work without holding it.
    fn ending(&self) -> Ending {
        Ending { task: self.0.abort_handle(), question: self.1.clone(), left: self.2.clone() }
    }
}

impl<T> Drop for Work<T> {
    fn drop(&mut self) {
        self.ending().end();
    }
}

/// What ends work begun for a request: its task at the end of its turn on
/// a thread, and a question it is for at once, so that the question is
/// given no more memory and what it holds is counted as on its way back
/// from then ([`crate::held::Own::let_go`]). What the question reads is
/// let go of in the same moment: the reading of its plan has no turn at
/// the scans' room or at a table's pace from then, whichever thread has
/// or has not come to end what reads for it ([`crate::held::Leave`]).
struct Ending {
    task: tokio::task::AbortHandle,
    question: Arc<crate::held::Leave>,
    left: Option<Left>,
}

impl Ending {
    fn end(&self) {
        self.question.gone();
        self.task.abort();
        if let Some((at_work, asked)) = &self.left {
            at_work.gone(asked.clone(), self.task.clone());
        }
    }
}

impl<T> Future for Work<T> {
    type Output = Result<T, tokio::task::JoinError>;

    fn poll(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Self::Output> {
        std::pin::Pin::new(&mut self.0).poll(cx)
    }
}

/// A part of a reply sent as its rows are read, and whether the reply ends
/// with it whatever is made after it.
type Part = (Result<Frame<Bytes>, Cut>, bool);

/// The connection a request came on, to be told to close: it is let go of
/// then with whatever of a reply was not taken. Given to each request by
/// what serves its connection ([`take`]).
///
/// One of HTTP/1 carries one request at a time, and is closed for a reply
/// that is overdue and not taken. One of HTTP/2 carries many, and nothing
/// the reader has ends one stream of it whose asker takes nothing: hyper
/// asks a reply for its next part only when the peer has given the stream
/// room, and gives a service no other hold on the stream. So the requests
/// on a connection are counted, and those of them whose replies are
/// overdue and untaken: see [`Carries::closed_for_the_untaken`].
#[derive(Clone, Default)]
struct Closing(Arc<Connection>);

#[derive(Default)]
struct Connection {
    close: tokio::sync::Notify,
    carries: Mutex<Carries>,
}

/// What a connection carries now.
#[derive(Default, Clone, Copy, Debug, PartialEq)]
struct Carries {
    /// The requests taken on it whose replies have not been sent to their
    /// end or let go of.
    in_flight: usize,
    /// Those of them whose replies are overdue and untaken ([`watched`]).
    untaken: usize,
}

/// How many replies on one connection of HTTP/2 may be overdue and untaken
/// with the connection kept for what else it carries. Each holds a stream
/// of the [`STREAMS`] a connection may have, and what HTTP/2 itself keeps
/// of a stream, until its asker takes it up or the connection ends.
const MOST_UNTAKEN: usize = 16;

/// HTTP/2: how many requests one connection may have under way. What the
/// standard advises a server not to go below (RFC 9113, 6.5.2), and half of
/// what hyper allows unasked: a reader's questions at once are bounded by
/// what it may answer at once, and each stream may hold up to 400 KiB of a
/// reply that its peer has room for and the network has not taken (hyper's
/// own bound on what it writes ahead for a stream, kept as it is).
const STREAMS: u32 = 100;

/// HTTP/2: how often a connection is asked whether its peer is there, also
/// when nothing is asked on it, and how long the answer may take before
/// the connection is closed. A peer that is gone without a word, as one is
/// whose machine or network went away, is noticed by nothing else.
const PING_EVERY: Duration = Duration::from_secs(20);
const PING_WITHIN: Duration = Duration::from_secs(20);

impl Carries {
    /// Whether the connection is to be closed for the replies on it that
    /// are overdue and untaken: when it carries nothing else, as one of
    /// HTTP/1 is closed for its one, and when there are more of them than
    /// [`MOST_UNTAKEN`], whatever else it carries.
    fn closed_for_the_untaken(&self) -> bool {
        self.untaken > 0 && (self.untaken >= self.in_flight || self.untaken > MOST_UNTAKEN)
    }
}

impl Closing {
    fn close(&self) {
        self.0.close.notify_one();
    }

    /// What the connection carries, changed by `change`, and the
    /// connection told to close if it is to be for that.
    fn carries(&self, change: impl FnOnce(&mut Carries)) {
        let mut carries = self.0.carries.lock().unwrap_or_else(|poisoned| poisoned.into_inner());
        change(&mut carries);
        if carries.closed_for_the_untaken() {
            self.close();
        }
    }

    /// A request taken on the connection: in flight until what is returned
    /// is let go of.
    fn request(&self) -> InFlight {
        self.carries(|carries| carries.in_flight += 1);
        InFlight(self.clone())
    }
}

/// A request in flight on its connection.
struct InFlight(Closing);

impl Drop for InFlight {
    fn drop(&mut self) {
        self.0.carries(|carries| carries.in_flight -= 1);
    }
}

/// A reply's body as its connection carries it: the request is in flight
/// until this is let go of, which is when the reply has been sent to its
/// end or its asker has gone. The body is let go of first, and a reply
/// counted as untaken is no longer counted by then ([`Parts`]).
struct Carried {
    body: Body,
    _in_flight: InFlight,
}

impl hyper::body::Body for Carried {
    type Data = Bytes;
    type Error = Cut;

    fn poll_frame(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<Result<Frame<Bytes>, Cut>>> {
        std::pin::Pin::new(&mut self.body).poll_frame(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.body.is_end_stream()
    }

    fn size_hint(&self) -> hyper::body::SizeHint {
        self.body.size_hint()
    }
}

/// What the reader holds of a reply sent in parts for its asker to take.
/// The reply has it ([`Parts`]), and the watch on its question's time,
/// which lets go of it when the reply is overdue ([`watched`]).
#[derive(Default)]
struct Kept {
    /// The parts made and not taken: none once they are let go of.
    taken: Option<tokio::sync::mpsc::Receiver<Part>>,
    /// Whether the reply is counted among its connection's untaken ones.
    untaken: bool,
    /// Whether the reply itself has been let go of.
    ended: bool,
}

fn kept(of: &Mutex<Kept>) -> std::sync::MutexGuard<'_, Kept> {
    of.lock().unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// The parts of an answer sent as its rows are read, as they are made.
///
/// This is asked for a part when the connection has room to send one, and
/// not otherwise: an asker that takes nothing is never asked on behalf of.
/// So nothing that has to happen at a time is left to it. That a question's
/// time is over is seen to by a task of its own, [`watched`].
struct Parts {
    kept: Arc<Mutex<Kept>>,
    /// The connection the reply is on, where it may carry other requests
    /// and counts its untaken replies.
    on: Option<Closing>,
    /// The reading: ended when the reply is let go of, as it is when its
    /// asker has gone.
    _work: Work<()>,
    /// The watch on the question's time, ended with the reply.
    watch: Option<tokio::task::JoinHandle<()>>,
    /// Of a part of another reader's question, what says in the reply that
    /// its reader is there ([`there`]).
    _there: Option<EndedWith>,
    ended: bool,
    /// How the reply ends if no more parts come and the last was not said
    /// to be the last.
    end: End,
    /// Of a part of another reader's question: what the question is told
    /// by when this reply is let go of before its end ([`LetGo`]).
    let_go: Option<Arc<AtomicBool>>,
}

/// How a reply sent in parts ends when the parts stop coming without one
/// that was said to be the last: by the reading having handed on the whole
/// answer (`whole`), or else short. The reading sets `whole` once the
/// answer's last bytes are among the parts; a reading that ends without
/// that (it panicked, or its task was ended and what would have said why
/// was not taken in time) has not answered, and its reply is not to end as
/// a whole answer's does.
struct End {
    form: Form,
    whole: Arc<AtomicBool>,
    /// Whether the watch ended the question for its time, and that time.
    timed: Arc<AtomicBool>,
    limit: Option<Duration>,
    /// Whether how the question ended has been said, and counted.
    said_so: Arc<AtomicBool>,
    served: Arc<Served>,
}

impl End {
    /// The part a reply ends with when its parts stopped short of the
    /// answer's end: why, as the last line, in a form that has a place for
    /// it; the reply cut in the others ([`Cut`]). `None` for a whole
    /// answer.
    fn short(&self) -> Option<Result<Frame<Bytes>, Cut>> {
        if self.whole.load(Relaxed) {
            return None;
        }
        let why = match (self.timed.load(Relaxed), self.limit) {
            (true, Some(limit)) => Unanswered::Time(limit),
            _ => Unanswered::Failed(anyhow::anyhow!("the reading of the answer ended before the answer did")),
        };
        // Counted here if nothing has said how the question ended: a
        // reading that panicked said nothing.
        if !self.said_so.swap(true, Relaxed) {
            self.served.count(&why);
        }
        Some(if self.form.says_what_went_wrong() { Ok(Frame::data(self.form.last(&no_answer(told(&why).1, &why)))) } else { Err(Cut) })
    }
}

impl futures::Stream for Parts {
    type Item = Result<Frame<Bytes>, Cut>;

    fn poll_next(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<Self::Item>> {
        use std::task::Poll;
        let this = &mut *self;
        if this.ended {
            return Poll::Ready(None);
        }
        let mut kept = kept(&this.kept);
        let Some(taken) = kept.taken.as_mut() else {
            // Let go of as overdue, with the parts not taken: the reply
            // ends short, whatever was among them.
            this.ended = true;
            return Poll::Ready(Some(Err(Cut)));
        };
        match taken.poll_recv(cx) {
            Poll::Ready(Some((part, last))) => {
                this.ended = last || part.is_err();
                Poll::Ready(Some(part))
            }
            // No more parts, and none was said to be the last: the answer
            // is whole if the reading said so, and else the reply says
            // that it is not.
            Poll::Ready(None) => {
                this.ended = true;
                Poll::Ready(this.end.short())
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl Drop for Parts {
    fn drop(&mut self) {
        // A part's question is told that its reply was let go of before
        // its end, and told before the reading is ended, which is with
        // this. A reply taken to its end tells nothing: its last part said
        // how the question ended, and a question whose time was over is
        // counted as that however late its reading comes to end.
        if let (false, Some(let_go)) = (self.ended, &self.let_go) {
            let_go.store(true, Relaxed);
        }
        if let Some(watch) = &self.watch {
            watch.abort();
        }
        let mut kept = kept(&self.kept);
        kept.ended = true;
        kept.taken = None;
        if let (true, Some(on)) = (std::mem::take(&mut kept.untaken), &self.on) {
            on.carries(|carries| carries.untaken -= 1);
        }
    }
}

/// What a question whose answer is sent in parts is watched with, from its
/// first part on, by the threads that take requests.
struct Watch {
    /// When the question will have run [`LATE`] longer than it may, and
    /// how long it may.
    due: (tokio::time::Instant, Duration),
    /// Whether the question has been ended and its asker told how, which
    /// is done once: by the reading, or by the watch.
    said_so: Arc<AtomicBool>,
    served: Arc<Served>,
    form: Form,
    /// Where the reading puts the parts, without keeping the reply open by
    /// having it.
    parts: tokio::sync::mpsc::WeakSender<Part>,
    /// What the reader holds of the reply, let go of when it is overdue.
    kept: Arc<Mutex<Kept>>,
    reading: Ending,
    /// The connection the request came on, and whether it may carry other
    /// requests, as one of HTTP/2 may.
    closing: Option<(Closing, bool)>,
    taken: Duration,
    /// Set when the watch ends the question: for what the reply says if
    /// what is said here is not taken in time ([`End`]).
    timed: Arc<AtomicBool>,
    /// Why the question has no answer, where the reading knows it and its
    /// last line waits for what the question held.
    known: Arc<Known>,
}

/// The watch on the time of a question whose answer is sent in parts. A
/// task of its own on the threads that take requests, because nothing else
/// is certain to be run when the time is over: the reading may be waiting
/// for a thread that questions have every one of, or for an asker that
/// takes nothing to take a part, and the reply's stream is asked for a
/// part only when the connection can send one.
///
/// When the time is over and the reading has not ended the question, it is
/// ended here: counted, the reading let go of with the place, the memory
/// and the scans it held, and why put after the parts already made, for an
/// asker that takes them. [`Limits::taken`] after that, a reply that has
/// not been taken to its end is overdue, whoever ended the question. By
/// then nothing of the question is held but the parts not taken, and those
/// are let go of, with a reading that waits for one of them to be taken.
/// A connection of HTTP/1 is closed. One of HTTP/2 may carry other
/// requests: the reply is counted among its untaken ones, and the
/// connection closed when it carries nothing else or too many of them
/// ([`Carries::closed_for_the_untaken`]). Until then the stream stays, with
/// what HTTP/2 itself keeps of it: its asker, if it takes the reply up
/// after all, finds it ended short.
async fn watched(watch: Watch) {
    let Watch { due: (at, limit), said_so, served, form, parts, kept: held, reading, closing, taken, timed, known } = watch;
    tokio::time::sleep_until(at).await;
    // The reply is held open before anything is said. A reading that finds
    // the end said lets go of the reply at once, as does one that is ended
    // here: if that were all that held it, the reply would end as a whole
    // answer's does, short and without a word of why.
    let parts = parts.upgrade();
    if !said_so.swap(true, Relaxed) {
        // A failure the reading knew before the time was over is told as
        // itself: its last line was waiting for what the question held.
        let why = known.at_its_time(&served, limit);
        timed.store(matches!(why, Unanswered::Time(_)), Relaxed);
        reading.end();
        if let Some(parts) = &parts {
            let said = if form.says_what_went_wrong() { Ok(Frame::data(form.last(&no_answer(told(&why).1, &why)))) } else { Err(Cut) };
            let _ = tokio::time::timeout(taken, parts.send((said, true))).await;
        }
    }
    // Not held any longer: a reply whose reading ended it ends when its
    // last part is taken.
    drop(parts);
    let Some(closed_at) = at.checked_add(taken) else { return };
    tokio::time::sleep_until(closed_at).await;
    // Overdue: this watch is ended with a reply that is taken to its end
    // or let go of, and is still here.
    reading.end();
    let mut kept = kept(&held);
    kept.taken = None;
    match closing {
        Some((closing, false)) => closing.close(),
        Some((closing, true)) if !kept.ended && !kept.untaken => {
            kept.untaken = true;
            closing.carries(|carries| carries.untaken += 1);
        }
        _ => {}
    }
}

/// A task ended with whatever holds this.
struct EndedWith(tokio::task::JoinHandle<()>);

impl Drop for EndedWith {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Puts among the `parts` of a part's reply, every so often, that its reader
/// is there ([`crate::forms::PART_THERE`]), for as long as the reply is being
/// made. An aggregate's part has nothing to say until it is done, and by
/// this the reader that asked for it tells one that works from one that is
/// gone, or stands still, without a word ([`crate::asking`]). Where what was
/// made waits to be taken nothing is put after it: that says as much. It is
/// not there while the threads that its own askers have take nothing up: what
/// a part is worked out of is read on those ([`crate::home`]), and one that
/// waits for them may wait as long as whatever holds them runs.
async fn there(parts: tokio::sync::mpsc::WeakSender<Part>, every: Duration) {
    loop {
        tokio::time::sleep(every).await;
        if crate::home::at_home(async {}).await.is_err() {
            return;
        }
        let Some(parts) = parts.upgrade() else { return };
        let _ = parts.try_send((Ok(Frame::data(crate::forms::frame_of_one_there())), false));
    }
}

/// The mark on a reply sent in parts as its rows are read: when the threads
/// that take requests say that its question's time is over, where it has a
/// time. For what reads such a reply inside the reader ([`mcp`]); nothing
/// of it is sent.
#[derive(Clone, Copy)]
struct InParts(Option<tokio::time::Instant>);

/// What is said after an answer in a form that does not count its own rows,
/// to an asker that takes trailers (`TE: trailers`).
const SAID_AFTER: &str = "siglake-row-count, siglake-truncated, siglake-stats";

/// How many frames of a part may be on their way at once: two that wait in
/// the reader to be taken, and one that is being sent.
const ON_THEIR_WAY: usize = 3;

/// What a part's rows hold from when its plan has given them until they are
/// sent, which nothing else counts to its question: the batch that is being
/// written, with the frame that is made of it, and the frames that wait. For
/// the states of a few groups that may be as much as the rows of the part.
#[derive(Default)]
struct OnTheirWay {
    /// The bytes of the last frames.
    frames: [usize; ON_THEIR_WAY],
}

impl OnTheirWay {
    /// What there is with `batch`, which is about to be written. It holds
    /// what it is a stretch of, and its frame is no longer than its own rows
    /// are.
    fn writes(&self, batch: &RecordBatch) -> usize {
        let rows = |column: &Arc<dyn Array>| -> usize {
            let rows = column.to_data();
            rows.get_slice_memory_size().unwrap_or_else(|_| rows.get_array_memory_size())
        };
        let made: usize = batch.columns().iter().map(rows).sum();
        self.frames.iter().sum::<usize>() + get_record_batch_memory_size(batch) + made
    }

    /// What there is once it was written, in `bytes`.
    fn written(&mut self, bytes: usize) -> usize {
        self.frames.rotate_left(1);
        self.frames[ON_THEIR_WAY - 1] = bytes;
        self.frames.iter().sum()
    }
}

/// Answer a question as its rows are read, in `form`. The reply does not
/// begin until the first rows are read, so a question that cannot be
/// answered at all is told so with a status, as one whose answer is sent
/// whole. After that the status has been sent. In lines of JSON a failure
/// is the last line, and an answer is whole only if its last line counts
/// its rows. The other forms have no place for it: the reply ends short,
/// and an answer is whole only if its reply ended as HTTP ends a body.
///
/// A part of another reader's question ([`Form::Part`]) begins sooner: when
/// its plan is made, with its columns and what is said beside them; or, where
/// that takes longer than a moment ([`crate::forms::THERE_EVERY`]), then, with
/// nothing but that this reader is there ([`there`]), which it goes on to say.
/// Its last frame says how it ended, whatever ended it.
async fn streamed(endpoint: &Endpoint, mut question: Question, asked: Asked, form: Form, after: bool, closing: Option<(Closing, bool)>) -> Response<Body> {
    #[cfg(test)]
    endpoint.ran_on.lock().expect("a test's threads").push(format!("a question on {}", std::thread::current().name().unwrap_or_default()));
    let (engine, served) = (endpoint.engine.clone(), endpoint.served.clone());
    // The longest a question may run here: no part is of one asked longer ago.
    let longest = endpoint.limits.time;
    // A part's question is told when the reader that asked lets go of it.
    let let_go = (form == Form::Part).then(|| Arc::new(AtomicBool::new(false)));
    question.let_go = let_go.clone();
    let (head, begun) = tokio::sync::oneshot::channel::<Result<(), Unanswered>>();
    // The parts wait in the reader for the asker to take them: no more
    // than two of them, and the reading waits with them.
    let (parts, taken) = tokio::sync::mpsc::channel::<Part>(2);
    let kept = Arc::new(Mutex::new(Kept { taken: Some(taken), ..Kept::default() }));
    let for_the_watch = parts.downgrade();
    let counted = served.clone();
    // When the threads that take requests say that the time is over, if
    // the reading has not.
    let due = asked.within.time.and_then(|limit| Some((tokio::time::Instant::now().checked_add(limit)?.checked_add(LATE)?, limit)));
    let said_so = Arc::new(AtomicBool::new(false));
    let saying = said_so.clone();
    // Set by the reading once the answer's last bytes are among the parts.
    let whole = Arc::new(AtomicBool::new(false));
    let handed_on = whole.clone();
    let known = Known::of(endpoint);
    let knowing = known.clone();
    #[cfg(test)]
    let reading_ends_after = *endpoint.reading_ends_after.lock().expect("a test's end");
    #[cfg(test)]
    let mut batches_read = 0usize;
    #[cfg(test)]
    let waits_after = endpoint.reading_waits.lock().expect("a test's wait").filter(|(words, _)| asked.query.contains(*words)).map(|(_, batches)| batches);
    #[cfg(test)]
    let writing_fails_at = *endpoint.writing_fails_at.lock().expect("a test's failure");
    let text = asked.query.clone();
    let there_every = endpoint.there_every();
    let there = (form == Form::Part).then(|| EndedWith(endpoint.on_parts(there(parts.downgrade(), there_every))));
    let work = endpoint.begin_asked(text, Some(question.stands_aside()), form == Form::Part, async move {
        // A part of another reader's question says its columns as soon as
        // its plan is made, with the terms it was planned on and the words
        // of its cut, and its rows when they come. The reader that asked
        // waits for as much of every part before it makes a plan of the
        // answer ([`crate::asking`]), and an aggregate's first rows are the
        // end of its part's work: were the columns sent with them, that
        // reader would begin its own part when every other was done. What
        // goes wrong from there on is said in the reply's last frame, which
        // a part's form has, and no longer by a status.
        let early = form == Form::Part;
        // Why there is no answer, by a status where the reply has not begun,
        // and by its last frame in a part's that has.
        let none = async |head: tokio::sync::oneshot::Sender<Result<(), Unanswered>>, why: Unanswered| {
            let Err(Err(why)) = head.send(Err(why)) else { return };
            if !early || parts.is_closed() || saying.swap(true, Relaxed) {
                return;
            }
            knowing.count(&counted, &why);
            let _ = parts.send((Ok(Frame::data(form.last(&no_answer(told(&why).1, &why)))), true)).await;
        };
        #[cfg(test)]
        if waits_after == Some(0) && !early {
            std::future::pending::<()>().await;
        }
        let tells: crate::Told = {
            let (known, served) = (knowing.clone(), counted.clone());
            Arc::new(move |why: &Unanswered| known.tell(&served, why))
        };
        let rows = crate::lanes::ASIDE
            .scope(question.stands_aside(), async {
                let within = asked.within.clone();
                match asked.part.clone() {
                    // A part of a question that was not asked lately is refused before
                    // anything is read or planned for it.
                    Some(part) => match part.asked_lately(longest, std::time::SystemTime::now()) {
                        Ok(()) => engine.part_known(asked.words(), within, part, Some(tells)).await,
                        Err(not_lately) => Err(Unanswered::of(not_lately)),
                    },
                    None => engine.rows_known(asked.words(), within, Some(tells)).await,
                }
            })
            .await;
        question.came_to(&rows);
        let mut rows = match rows {
            Ok(rows) => rows,
            Err(why) => {
                drop(question);
                return none(head, why).await;
            }
        };
        let mut next = match early {
            true => None,
            false => match rows.next().await {
                Some(Err(why)) => return drop(head.send(Err(why))),
                next => next,
            },
        };
        let begun = Written::begin(form, &rows.columns, &rows.schema);
        #[cfg(test)]
        let begun = if writing_fails_at == Some(0) { Err(anyhow::anyhow!("a test's failure of the writing")) } else { begun };
        let may = match &next {
            Some(Ok(batch)) if matches!(form, Form::Lines | Form::Csv) => crate::forms::as_text_may(batch, form == Form::Lines),
            _ => Ok(()),
        };
        let (mut written, first) = match may.and_then(|()| begun.map_err(Unanswered::Failed)) {
            Ok(begun) => begun,
            Err(why) => {
                knowing.tell(&counted, &why);
                rows.given_up().await;
                drop((question, rows));
                return none(head, why).await;
            }
        };
        // An asker who has gone takes no part, and the reading is ended
        // with the reply that is let go of then. A part's reply may have
        // begun without waiting for this.
        if (head.send(Ok(())).is_err() && !early) || (!first.is_empty() && parts.send((Ok(Frame::data(first)), false)).await.is_err()) {
            return;
        }
        let mut on_their_way = early.then(OnTheirWay::default);
        if early {
            // For a test: a part whose plan is made and whose first rows
            // do not come.
            #[cfg(test)]
            if waits_after == Some(0) {
                std::future::pending::<()>().await;
            }
            next = rows.next().await;
        }
        let read = loop {
            let part = match next {
                Some(Ok(batch)) => on_their_way.as_ref().map_or(Ok(()), |way| rows.asks_beside(way.writes(&batch))).and_then(|()| written.rows(&batch).map_err(Unanswered::Failed)),
                Some(Err(why)) => Err(why),
                None => break Ok(()),
            };
            #[cfg(test)]
            let part = if writing_fails_at == Some(batches_read + 1) { Err(Unanswered::Failed(anyhow::anyhow!("a test's failure of the writing"))) } else { part };
            match part {
                // A Parquet file's rows wait until they make a row group.
                Ok(part) if part.is_empty() => {}
                Ok(part) => {
                    if let Some(way) = &mut on_their_way {
                        rows.holds_beside(way.written(part.len()));
                    }
                    if parts.send((Ok(Frame::data(part)), false)).await.is_err() {
                        return;
                    }
                }
                Err(why) => break Err(why),
            }
            #[cfg(test)]
            {
                batches_read += 1;
                assert!(reading_ends_after.is_none_or(|after| batches_read < after), "a test's end of the reading after {batches_read} batches");
                if waits_after == Some(batches_read) {
                    std::future::pending::<()>().await;
                }
            }
            next = rows.next().await;
        };
        let stats = rows.stats(&engine);
        let made = read.and_then(|()| written.end(rows.rows, rows.truncated, &stats).map_err(Unanswered::Failed));
        let (count, truncated) = (rows.rows as u64, rows.truncated);
        // An answer that will not be given: where the reading did not end
        // of itself, as for rows that cannot be put in the form asked for,
        // it is let go of here, and its asker is told as one refused is,
        // once what the question held is given back. A question out of
        // time is told so at once.
        if let Err(why) = &made {
            if !matches!(why, Unanswered::Time(_)) {
                knowing.tell(&counted, why);
                rows.given_up().await;
            }
        }
        // The question is ended here, and how is said once. If the threads
        // that take requests have said that its time is over, that is what
        // its asker was told: nothing made here a moment late is sent
        // after it, or counted.
        if saying.swap(true, Relaxed) {
            return;
        }
        // What the question held is given back before its asker has taken
        // the last of the reply. An asker that takes nothing holds no place
        // by it; and one that is slow has the last line of an answer whose
        // every row was read in time, however late it takes it, and is not
        // told that the time is over. So an answer is counted as given once
        // it is made, as one sent whole is.
        match made {
            Ok(last) => {
                question.answered();
                drop((question, rows));
                if !last.is_empty() && parts.send((Ok(Frame::data(last)), false)).await.is_err() {
                    return;
                }
                // The whole answer is among the parts: the reply may end
                // as a whole answer's does.
                handed_on.store(true, Relaxed);
                if after {
                    let mut said = hyper::HeaderMap::new();
                    said.insert("siglake-row-count", hyper::header::HeaderValue::from(count));
                    said.insert("siglake-truncated", hyper::header::HeaderValue::from_static(if truncated { "true" } else { "false" }));
                    if let Ok(stats) = hyper::header::HeaderValue::from_str(&stats.to_string()) {
                        said.insert("siglake-stats", stats);
                    }
                    let _ = parts.send((Ok(Frame::trailers(said)), true)).await;
                }
            }
            Err(why) => {
                knowing.count(&counted, &why);
                let said = if form.says_what_went_wrong() { Ok(Frame::data(form.last(&no_answer(told(&why).1, &why)))) } else { Err(Cut) };
                drop((question, rows));
                let _ = parts.send((said, true)).await;
            }
        }
    });
    // A request for a part that is let go of while its reply has not begun
    // tells the part's question so. Made after the work and so let go of
    // before it: the question is told first, and its work ended then.
    let asker = LetGo(let_go);
    // Before the first rows the time may be over as well: the reading says
    // so, or it is said here and the reading ended with what is let go of.
    // Said once here too: a reading that ended its question in the moment
    // the time was over has said that it began, and its answer is the reply.
    let mut begun = begun;
    // A part's reply does not wait for long: it begins, and says that this
    // reader is there. What the part comes to is said in it then.
    let begins = match form {
        Form::Part => match tokio::time::timeout(there_every, &mut begun).await {
            Ok(begun) => Some(begun),
            Err(_) => {
                begun.close();
                Some(begun.try_recv().or(Ok(Ok(()))))
            }
        },
        _ => None,
    };
    let begun = match (begins, due) {
        (Some(begins), _) => begins,
        (None, Some((at, limit))) => match tokio::time::timeout_at(at, &mut begun).await {
            Ok(begun) => begun,
            Err(_) if said_so.swap(true, Relaxed) => begun.await,
            // A failure the reading knew before the time was over is told
            // as itself: its reply was waiting for what the question held.
            Err(_) => Ok(Err(known.at_its_time(&served, limit))),
        },
        (None, None) => begun.await,
    };
    let let_go = asker.begun();
    match begun {
        Ok(Ok(())) => {
            let response = Response::builder().status(StatusCode::OK).header("content-type", form.content_type()).extension(InParts(due.map(|(at, _)| at)));
            let response = if after { response.header("trailer", SAID_AFTER) } else { response };
            // From here on the time is watched by a task of its own: see [`watched`].
            let timed = Arc::new(AtomicBool::new(false));
            let end = End { form, whole, timed: timed.clone(), limit: due.map(|(_, limit)| limit), said_so: said_so.clone(), served: served.clone() };
            let on = closing.as_ref().filter(|(_, carries_others)| *carries_others).map(|(closing, _)| closing.clone());
            let watch = due.map(|due| tokio::spawn(watched(Watch { due, said_so, served, form, parts: for_the_watch, kept: kept.clone(), reading: work.ending(), closing, taken: endpoint.limits.taken, timed, known })));
            response.body(StreamBody::new(Parts { kept, on, _work: work, watch, _there: there, ended: false, end, let_go }).boxed_unsync()).expect("a response")
        }
        Ok(Err(why)) => {
            known.count(&served, &why);
            not_answered(why)
        }
        // The task ended without a word: it panicked.
        Err(_) => unanswered(StatusCode::INTERNAL_SERVER_ERROR, "failed", "the question could not be answered"),
    }
}

/// The server's parts, as each request needs them.
pub struct Endpoint {
    pub engine: Arc<Engine>,
    served: Arc<Served>,
    pub tokens: Option<Arc<Tokens>>,
    pub ready_unread: bool,
    pub limits: Limits,
    /// What the Model Context Protocol is answered with ([`mcp`]).
    pub mcp: mcp::Desk,
    /// Whom the reader answers ([`siglake::allowed`]): what it was told
    /// is allowed ([`Endpoint::allows`]), or nothing.
    allowed: OnceLock<Allowed>,
    /// What each workspace may ask at once, where a file says
    /// ([`siglake::limits`]).
    pub held_to: Option<Arc<siglake::limits::Limits>>,
    /// The readers this one answers parts of their questions to, once it
    /// is told that it has peers ([`Endpoint::answers_parts`]): until
    /// then, and for a reader that never is, no part is answered.
    peers: OnceLock<Arc<crate::shared::Peers>>,
    /// The threads questions are answered on, once the endpoint is served
    /// ([`serve`]): the ones it was started on.
    questions: OnceLock<tokio::runtime::Handle>,
    /// The threads requests are taken on, once the endpoint is served.
    taking: OnceLock<tokio::runtime::Handle>,
    /// The threads questions are answered on, looked at ([`at_work`]).
    at_work: Arc<at_work::AtWork>,
    /// How many threads parts of other readers' questions are answered with
    /// ([`Endpoint::threads_of_parts`]), and those threads once the endpoint
    /// of a reader that has peers is served ([`crate::home`]).
    parts_threads: OnceLock<usize>,
    parts_on: OnceLock<tokio::runtime::Handle>,
    /// Those threads, looked at as the others are and counted apart: a part
    /// left at work holds none of a thread the reader's own askers have.
    parts_at_work: Arc<at_work::AtWork>,
    /// How often a part's reply says that this reader is there, as a test
    /// says it.
    #[cfg(test)]
    there_told: std::sync::Mutex<Option<Duration>>,
    /// How long a request for a part may take to come, as a test says it.
    #[cfg(test)]
    comes_within_told: std::sync::Mutex<Option<Duration>>,
    /// The turn of whoever asks what takes work to say ([`diagnosed`]).
    diagnosing: Arc<tokio::sync::Semaphore>,
    /// How long that work takes besides, for a test of where it is done.
    #[cfg(test)]
    diagnosing_takes: std::sync::Mutex<Duration>,
    /// How often work begun for a request ([`Endpoint::begin`]) was given a
    /// thread: for a test that work nobody waits for is given none.
    #[cfg(test)]
    work_run: Arc<AtomicU64>,
    /// How long an answer sent whole waits before it is written out, and
    /// how long after before it is said to be the reply: for a test of
    /// what happens when either is not done in time.
    #[cfg(test)]
    writing_takes: std::sync::Mutex<(Duration, Duration)>,
    /// After how many batches of rows the reading of an answer sent in
    /// parts ends without a word, as one that panics does: for a test of
    /// how such a reply ends.
    #[cfg(test)]
    reading_ends_after: std::sync::Mutex<Option<usize>>,
    /// The name of the thread each answer sent in parts was begun on,
    /// which is where its question's time is kept, and of the thread each
    /// watch given to the threads that take requests first ran on
    /// ([`Endpoint::watching`]), said by the watch itself; and where each
    /// message of the protocol was begun and each asking of the reader
    /// made ([`mcp`]): for tests of where each is.
    #[cfg(test)]
    ran_on: Arc<std::sync::Mutex<Vec<String>>>,
    /// The reading of a question whose words hold this waits, after that
    /// many batches of its rows and before the first where that is none,
    /// for as long as the question is let run: for tests of what becomes
    /// of a question whose rows are slow to come, and of its answer.
    #[cfg(test)]
    reading_waits: std::sync::Mutex<Option<(&'static str, usize)>>,
    /// How long an answering is left where questions are answered with
    /// bytes that are already made, where a test would have it longer
    /// than it is ([`mcp`]): for tests of where such bytes are read while
    /// those threads are free, which no stall of the machine is to fail.
    #[cfg(test)]
    left_there: std::sync::Mutex<Option<Duration>>,
    /// What a test sees and holds of the telling of why a question has no
    /// answer ([`Known::tell`]).
    #[cfg(test)]
    telling: Arc<Telling>,
    /// Where the writing of an answer sent in parts fails: at its
    /// beginning (0), or at that batch of its rows, counted from 1. For a
    /// test of what the asker of such a question is told.
    #[cfg(test)]
    writing_fails_at: std::sync::Mutex<Option<usize>>,
}

impl Endpoint {
    pub fn new(engine: Arc<Engine>, tokens: Option<Arc<Tokens>>, ready_unread: bool, limits: Limits) -> Arc<Endpoint> {
        Endpoint::held_to(engine, tokens, ready_unread, limits, None)
    }

    /// One that holds each workspace to the questions at once that the
    /// file of `held_to` says of it.
    pub fn held_to(engine: Arc<Engine>, tokens: Option<Arc<Tokens>>, ready_unread: bool, limits: Limits, held_to: Option<Arc<siglake::limits::Limits>>) -> Arc<Endpoint> {
        Arc::new(Endpoint {
            engine,
            served: Arc::new(Served::default()),
            tokens,
            ready_unread,
            limits,
            mcp: mcp::Desk::default(),
            allowed: OnceLock::new(),
            held_to,
            peers: OnceLock::new(),
            questions: OnceLock::new(),
            taking: OnceLock::new(),
            at_work: Arc::default(),
            parts_threads: OnceLock::new(),
            parts_on: OnceLock::new(),
            parts_at_work: Arc::default(),
            #[cfg(test)]
            there_told: std::sync::Mutex::default(),
            #[cfg(test)]
            comes_within_told: std::sync::Mutex::default(),
            diagnosing: Arc::new(tokio::sync::Semaphore::new(1)),
            #[cfg(test)]
            diagnosing_takes: std::sync::Mutex::default(),
            #[cfg(test)]
            work_run: Arc::default(),
            #[cfg(test)]
            writing_takes: std::sync::Mutex::default(),
            #[cfg(test)]
            reading_ends_after: std::sync::Mutex::default(),
            #[cfg(test)]
            ran_on: Arc::default(),
            #[cfg(test)]
            reading_waits: std::sync::Mutex::default(),
            #[cfg(test)]
            left_there: std::sync::Mutex::default(),
            #[cfg(test)]
            telling: Arc::default(),
            #[cfg(test)]
            writing_fails_at: std::sync::Mutex::default(),
        })
    }

    /// What the reader was told is allowed (`--allow`): said once, before
    /// the endpoint is served. Told nothing, a reader that asks for no
    /// token answers no request that bears an origin, and one on loopback
    /// none under a name that is not the machine's own; one that asks for
    /// a token holds a request to its name once a name is listed here
    /// ([`siglake::allowed`]). The protocol's address holds a request's
    /// origin to the same list ([`mcp`]).
    pub fn allows(&self, listed: Vec<siglake::allowed::Listed>) {
        let _ = self.allowed.set(Allowed::of("reader", listed, self.tokens.is_some()));
    }

    /// The spare threads of the runtime it is served on, and with how many
    /// questions left at work it is not well ([`at_work`]): said once, before
    /// the endpoint is served. Told nothing, there are none to spare.
    pub fn threads(&self, threads: Threads) {
        self.at_work.told(threads);
    }

    /// How many threads parts of other readers' questions are answered
    /// with, beside those the reader answers its own askers with: said
    /// once, before the endpoint is served. Told nothing, half as many
    /// ([`crate::home::threads_for`]). A reader without peers has none.
    pub fn threads_of_parts(&self, threads: usize) {
        let _ = self.parts_threads.set(threads);
    }

    fn allowed(&self) -> &Allowed {
        self.allowed.get_or_init(|| Allowed::of("reader", Vec::new(), self.tokens.is_some()))
    }

    /// The reader is told that it has peers: from here on it answers a
    /// part of a question to a request that `peers` admits. Told once.
    pub fn answers_parts(&self, peers: Arc<crate::shared::Peers>) {
        let _ = self.peers.set(peers);
    }

    /// Begin `work` on the threads questions are answered on, which are not
    /// the ones a request is taken on: the request waits for it there, and
    /// what was begun is ended if the request is let go of. On its own task
    /// besides, so that work that panics takes its task and not the
    /// connection.
    fn begin<W>(&self, work: W) -> Work<W::Output>
    where
        W: Future + Send + 'static,
        W::Output: Send + 'static,
    {
        #[cfg(test)]
        let work = {
            let run = self.work_run.clone();
            async move {
                run.fetch_add(1, Relaxed);
                work.await
            }
        };
        // Not served: asked as it is, on the threads of whoever asks.
        Work::on(self.questions.get(), work)
    }

    /// A question of `workspaces` begun, with its place among those under
    /// way, or what is said to one that has none. Its workspace's own limit
    /// before the reader's: a question over that is told so, and takes none
    /// of the places the reader has for every workspace.
    fn placed(&self, workspaces: &[String]) -> Result<Question, Box<Response<Body>>> {
        let busy = |status, why: String| {
            let mut response = unanswered(status, "busy", why);
            response.headers_mut().insert("retry-after", hyper::header::HeaderValue::from_static("1"));
            Box::new(response)
        };
        let places = match self.held_to.as_ref().map(|held_to| self.served.place(workspaces, held_to)).transpose() {
            Ok(places) => places.flatten(),
            Err(NoPlace { workspace, most }) => {
                self.served.refused.fetch_add(1, Relaxed);
                return Err(busy(StatusCode::TOO_MANY_REQUESTS, format!("{most} questions of the workspace {workspace:?} are being answered, as many as may be at once: ask again")));
            }
        };
        let Some(mut question) = self.served.begin(self.limits.at_once) else {
            return Err(busy(StatusCode::SERVICE_UNAVAILABLE, "as many questions are being answered as may be at once: ask again".into()));
        };
        question.places = places;
        Ok(question)
    }

    /// [`Endpoint::begin`], of the work of a question whose words are `text`:
    /// known from then on, should it not end when its asker is gone.
    /// `aside` takes it out of the questions under way. The work of a
    /// `part` of another reader's question is begun on the threads that
    /// parts are answered on ([`crate::home`]).
    fn begin_asked<W>(&self, text: String, aside: Option<Arc<dyn Fn(bool) + Send + Sync>>, part: bool, work: W) -> Work<W::Output>
    where
        W: Future + Send + 'static,
        W::Output: Send + 'static,
    {
        let asked = at_work::Asked::of(text, aside);
        let known = asked.clone().known(work);
        let (mut work, at_work) = match self.parts_on.get().filter(|_| part) {
            Some(parts) => (Work::on(Some(parts), known), &self.parts_at_work),
            None => (self.begin(known), &self.at_work),
        };
        work.2 = Some((at_work.clone(), asked));
        work
    }

    /// `task`, on the threads that parts are answered on.
    fn on_parts(&self, task: impl Future<Output = ()> + Send + 'static) -> tokio::task::JoinHandle<()> {
        match self.parts_on.get() {
            Some(parts) => parts.spawn(task),
            None => tokio::spawn(task),
        }
    }

    /// Whether the threads that parts are answered on take up what they are
    /// given, and those that they are read on ([`there`]): not where each
    /// has been in one turn for a while. Of a reader that answers none there
    /// is nothing to say.
    async fn parts_are_taken_up(&self) -> bool {
        let taken_up = async { drop(crate::home::at_home(async {}).await) };
        tokio::time::timeout(crate::forms::THERE_EVERY, self.on_parts(taken_up)).await.is_ok()
    }

    /// How often a part's reply says that this reader is there.
    fn there_every(&self) -> Duration {
        #[cfg(test)]
        if let Some(every) = *self.there_told.lock().expect("a test's time") {
            return every;
        }
        crate::forms::THERE_EVERY
    }

    /// How long a request for a part may take to come.
    fn comes_within(&self) -> Duration {
        #[cfg(test)]
        if let Some(within) = *self.comes_within_told.lock().expect("a test's time") {
            return within;
        }
        COMES_WITHIN
    }

    /// The lines of `/metrics` about the threads that parts are answered
    /// with, of a reader that has some.
    fn threads_counted(&self) -> String {
        if self.peers.get().is_none() {
            return String::new();
        }
        let threads = self.parts_on.get().map_or(0, |parts| parts.metrics().num_workers());
        format!("siglake_query_parts_threads {threads}\nsiglake_query_parts_left_at_work {}\n", self.parts_at_work.left())
    }

    /// Do `work` on the threads requests are taken on, whichever threads
    /// ask for it: what keeps a question's time is there, where something
    /// is certain to be run when the time is over. Ended when it is let go
    /// of, as work begun for a request is.
    fn taken<W>(&self, work: W) -> Work<W::Output>
    where
        W: Future + Send + 'static,
        W::Output: Send + 'static,
    {
        // Not served: on the threads of whoever asks.
        Work::on(self.taking.get(), work)
    }

    /// A task of its own on the threads requests are taken on, as a watch
    /// is ([`watched`]).
    fn watching<W>(&self, watch: W) -> tokio::task::JoinHandle<()>
    where
        W: Future<Output = ()> + Send + 'static,
    {
        match self.taking.get() {
            Some(taking) => {
                #[cfg(test)]
                let watch = {
                    let ran_on = self.ran_on.clone();
                    async move {
                        ran_on.lock().expect("a test's threads").push(format!("a watch on {}", std::thread::current().name().unwrap_or_default()));
                        watch.await
                    }
                };
                taking.spawn(watch)
            }
            None => tokio::spawn(watch),
        }
    }
}

/// What of the reader a GET reads, as the reader says at start where a
/// page in a browser can read it ([`Allowed::said_at_start`]).
const BY_GET: &str = "what the reader says of itself and the names of its tables (no rows: a question is a POST, and a page's POST bears the page's origin and is refused)";

/// What of that a reader with tokens says to anyone, without a token:
/// what tokens do not close.
const WITHOUT_A_TOKEN: &str = "/readyz, /healthz, /api/v1/version and /metrics less its lines that name tables";

/// Answer `request`, unless it bears an origin the reader was not told of
/// or asks under a name the reader does not know, where the reader holds
/// requests to those ([`siglake::allowed`]): held to that before anything
/// else of it is looked at, at every address and by every method, so that
/// nothing of a refused request is read, planned or run. A page of a
/// listed origin is told with its reply that it may read it, and its
/// asking whether it may ask is answered here, before a token is asked
/// for: a browser sends that asking without one.
///
/// A reader that asks for a token and was told of nothing, neither an
/// origin nor a name, answers as it would without any of this: nothing of
/// a request is looked at here, and nothing is added to a reply.
async fn handle<B>(endpoint: Arc<Endpoint>, request: Request<B>) -> Result<Response<Body>, Infallible>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let allowed = endpoint.allowed();
    if allowed.holds_to_nothing() {
        return handled(endpoint, request).await;
    }
    // The protocol's address holds a request's origin to the same list
    // itself, with a token as without, and counts what it refuses
    // ([`mcp`]).
    let held_there = request.uri().path() == mcp::PATH && endpoint.mcp.served();
    let page = match allowed.judge(request.method(), request.uri(), request.headers(), held_there) {
        Judged::Answered(page) => page,
        Judged::MayAsk(said) => {
            let mut response = Response::new(Full::new(Bytes::new()).map_err(|never| match never {}).boxed_unsync());
            *response.status_mut() = StatusCode::NO_CONTENT;
            *response.headers_mut() = said;
            return Ok(response);
        }
        Judged::Refused(why) => {
            let mut response = unanswered(StatusCode::FORBIDDEN, "request", why.words("reader"));
            allowed.said(None, response.headers_mut());
            return Ok(response);
        }
    };
    let mut response = handled(endpoint.clone(), request).await?;
    endpoint.allowed().said(page.as_ref(), response.headers_mut());
    Ok(response)
}

/// Where one table is told of: its name follows, as a question names it.
const ONE_TABLE: &str = "/api/v1/tables/";

/// The longest the telling may take, where a question may not take less. It
/// has a question's place meanwhile, and reads a table's metadata and none
/// of its rows: some hundredths of a second, and a quarter of one where a
/// table of 190,000 files is read for the first time. So what takes ten
/// seconds waits for a store or a catalog that does not answer, and with a
/// question's own time (300 s as the reader ships) as many such requests as
/// the reader has places would keep every question out for minutes.
const ONE_TABLE_TIME: Duration = Duration::from_secs(10);

/// The name that a part of a request's path says, where a byte may be said
/// by its number (`%2F`). `None`: what that comes to is not text.
fn named_in(path: &str) -> Option<String> {
    let bytes = path.as_bytes();
    let (mut name, mut at) = (Vec::with_capacity(bytes.len()), 0);
    while let Some(byte) = bytes.get(at) {
        let figure = |at: usize| bytes.get(at).and_then(|byte| char::from(*byte).to_digit(16));
        match (byte, figure(at + 1), figure(at + 2)) {
            (b'%', Some(high), Some(low)) => {
                name.push((high * 16 + low) as u8);
                at += 3;
            }
            _ => {
                name.push(*byte);
                at += 1;
            }
        }
    }
    String::from_utf8(name).ok()
}

/// Answer `request`, which [`handle`] has let through.
async fn handled<B>(endpoint: Arc<Endpoint>, request: Request<B>) -> Result<Response<Body>, Infallible>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let Endpoint { engine, served, tokens, ready_unread, limits, held_to, peers, .. } = endpoint.as_ref();
    let peers = peers.get();
    let (engine, served) = (engine.clone(), served.clone());
    let path = request.uri().path().to_string();
    // A connection of HTTP/1 carries one reply at a time, and is closed
    // under one whose asker takes nothing ([`watched`]). One of HTTP/2 may
    // carry other questions beside it, another asker's among them where
    // something stands between askers and the reader: it is closed when it
    // carries nothing but such replies, or too many of them.
    let closing = request.extensions().get::<Closing>().cloned().map(|closing| (closing, request.version() >= hyper::Version::HTTP_2));
    let version = request.version();
    if request.method() == Method::GET && OF_ITSELF.contains(&path.as_str()) {
        if let Err(refused) = of_itself(tokens.as_deref(), request.headers().get(hyper::header::AUTHORIZATION).map(|value| value.as_bytes())) {
            return Ok(refused);
        }
    }
    Ok(match (request.method(), path.as_str()) {
        // One that is to be started again is given no more questions meanwhile.
        (&Method::GET, "/healthz" | "/readyz") if let Some(why) = endpoint.at_work.unwell() => reply(StatusCode::SERVICE_UNAVAILABLE, "text/plain", why),
        (&Method::GET, "/healthz") => reply(StatusCode::OK, "text/plain", "ok\n".into()),
        (&Method::GET, "/readyz") if *ready_unread || engine.tables_read() => reply(StatusCode::OK, "text/plain", "ok\n".into()),
        (&Method::GET, "/readyz") => reply(StatusCode::SERVICE_UNAVAILABLE, "text/plain", "reading the tables, or waiting for the catalog\n".into()),
        // Which reader this is, for a reader of its deployment that is to ask it for parts
        // ([`crate::asking`]): said to one that shows that it is, by a reader that was told it
        // has peers, once it is ready as `/readyz` says. A reader that was not told does not
        // know the path.
        (&Method::GET, crate::shared::WHO) if let Some(peers) = peers => match peers.door().asked(&borne_once(request.headers(), crate::shared::PEER).unwrap_or_default(), Instant::now(), SystemTime::now()) {
            Err(why) => shut(&served, why),
            Ok(_) if !(*ready_unread || engine.tables_read()) => unanswered(StatusCode::SERVICE_UNAVAILABLE, "busy", "reading the tables, or waiting for the catalog: this reader answers no part yet"),
            // Asked aside from any question whether it answers parts: one that is asked for a part
            // says so of its own accord ([`there`]).
            Ok(_) if request.uri().query() == Some(crate::shared::TAKES_PARTS) && !endpoint.parts_are_taken_up().await => unanswered(StatusCode::SERVICE_UNAVAILABLE, "busy", "every thread that this reader answers parts with, or its own askers, is at work and gives nothing back: it answers no part now"),
            Ok(asks) => reply(StatusCode::OK, "application/json", peers.who(&asks)),
        },
        (&Method::POST, crate::shared::WHO) if let Some(peers) = peers => a_part(&endpoint, peers, request, closing).await,
        (&Method::GET, "/stats") => reply(StatusCode::OK, "application/json", engine.totals().to_string()),
        // Open, as what scrapes it expects: but for the lines that name
        // tables, which are for whoever may be told of every workspace.
        (&Method::GET, "/metrics") => {
            let tables = of_itself(tokens.as_deref(), request.headers().get(hyper::header::AUTHORIZATION).map(|value| value.as_bytes())).is_ok();
            reply(StatusCode::OK, "text/plain; version=0.0.4", prometheus(&engine, &served, tables, peers.is_some()) + &endpoint.at_work.counted() + &endpoint.threads_counted() + &endpoint.allowed().counted("siglake_query") + &endpoint.mcp.counted(&endpoint))
        }
        (&Method::GET, "/held") => diagnosed(&endpoint, "application/json", move || engine.held().to_string()).await,
        (&Method::GET, "/heap") => diagnosed(&endpoint, "text/plain", || siglake::heap::sites(80)).await,
        (&Method::GET, "/heap/allocator") => diagnosed(&endpoint, "application/json", siglake::heap::allocator).await,
        (&Method::GET, "/api/v1/version") => reply(StatusCode::OK, "application/json", json!({"program": "siglake-query", "version": siglake::version::NUMBER, "commit": siglake::version::commit()}).to_string()),
        (&Method::GET, "/api/v1/tables") => {
            // The tables a question with this request's token may name:
            // with no tokens every table, and with a token those of the
            // workspaces it may ask of.
            let bearer = request.headers().get(hyper::header::AUTHORIZATION).map(|value| value.as_bytes().to_vec());
            let of = match tokens.as_ref().map(|tokens| tokens.workspaces(bearer.as_deref(), Right::Ask)) {
                Some(Err(why)) => return Ok(denied(why)),
                Some(Ok(of)) if !of.iter().any(|workspace| workspace == "*") => Some(of),
                _ => None,
            };
            match endpoint.begin(async move { engine.listed(of.as_deref()).await }).await {
                Err(err) => task_ended(err),
                Ok(Ok(tables)) => {
                    let tables: Vec<_> = tables.iter().map(|table| json!({"name": table.name, "workspace": table.workspace, "table": table.table})).collect();
                    reply(StatusCode::OK, "application/json", json!({"tables": tables}).to_string())
                }
                Ok(Err(why)) => not_answered(why),
            }
        }
        (&Method::GET, path) if path.starts_with(ONE_TABLE) => {
            // Held to its workspace as a question about it would be: by its
            // name before the catalog is asked for it, and by the table
            // found.
            let bearer = request.headers().get(hyper::header::AUTHORIZATION).map(|value| value.as_bytes().to_vec());
            // Without a token the file names, not even whether it is a name.
            if let Some(Err(why)) = tokens.as_ref().map(|tokens| tokens.check_all(bearer.as_deref(), Right::Ask, [])) {
                return Ok(denied(why));
            }
            let Some(name) = named_in(&path[ONE_TABLE.len()..]) else {
                return Ok(unanswered(StatusCode::NOT_FOUND, "table", format!("no table is named {:?}: what its bytes come to is not text", &path[ONE_TABLE.len()..])));
            };
            let workspaces = match engine.workspaces_asked(&format!("DESCRIBE {}", siglake_client::ask::quoted(&name))) {
                Ok(workspaces) => workspaces,
                Err(err) => return Ok(unanswered(StatusCode::NOT_FOUND, "table", format!("no table is named {name:?}: {err:#}"))),
            };
            let mut may = None;
            if let Some(tokens) = tokens {
                if let Err(why) = tokens.check_all(bearer.as_deref(), Right::Ask, workspaces.iter().map(String::as_str)) {
                    return Ok(denied(why));
                }
                may = Some(workspaces.clone());
            }
            // It reads the store, and the catalog too, each time it is asked: so it is bounded as a
            // question is, by a place among those under way and by a time, and counted as one.
            let mut question = match endpoint.placed(&workspaces) {
                Ok(question) => question,
                Err(none) => return Ok(*none),
            };
            let text = format!("DESCRIBE {}", siglake_client::ask::quoted(&name));
            let work = endpoint.begin_asked(text, None, false, async move { engine.described(&name, may.as_deref()).await });
            let within = limits.time.map_or(ONE_TABLE_TIME, |time| time.min(ONE_TABLE_TIME));
            let said = match tokio::time::timeout(within, work).await {
                Ok(Ok(said)) => said,
                Ok(Err(err)) => return Ok(task_ended(err)),
                Err(_) => Err(Unanswered::Time(within)),
            };
            question.came_to(&said);
            match said {
                // The key and its meaning are those `siglake retention` prints.
                Ok((table, retention)) => {
                    question.answered();
                    reply(StatusCode::OK, "application/json", json!({"name": table.name, "workspace": table.workspace, "table": table.table, "retention_seconds": retention.seconds()}).to_string())
                }
                Err(why) => {
                    served.count(&why);
                    not_answered(why)
                }
            }
        }
        (&Method::POST, "/api/v1/sql" | "/api/v1/explain" | "/api/v1/attributes" | "/api/v1/attributes/values") => {
            // Before the body is read: without a token the file names, nothing of the question is.
            // Nor with one that may ask of no workspace, as one that may only send: whatever the
            // question names, and if it names no table at all.
            let bearer = request.headers().get(hyper::header::AUTHORIZATION).map(|value| value.as_bytes().to_vec());
            // What the token may ask of is held to twice: the workspaces the question's words
            // name before it is planned, below, and the tables its plan reads once it is made
            // ([`Within::workspaces`]). One for every workspace is held to nothing.
            let may_ask_of: Option<Arc<[String]>> = match tokens.as_ref().map(|tokens| tokens.workspaces(bearer.as_deref(), Right::Ask)) {
                Some(Err(why)) => return Ok(denied(why)),
                Some(Ok(may_ask_of)) if may_ask_of.is_empty() => return Ok(unanswered(StatusCode::FORBIDDEN, "token", "the token is not for asking: it may ask of no workspace")),
                Some(Ok(may_ask_of)) if !may_ask_of.iter().any(|workspace| workspace == "*") => Some(may_ask_of.into()),
                _ => None,
            };
            // What is asked of a table's attributes is a list of a few, and
            // its answer is JSON whatever forms its asker takes rows in.
            let of_attributes = path.starts_with("/api/v1/attributes");
            let form = match of_attributes {
                true => Form::Whole,
                false => Form::accepted(request.headers().get_all(hyper::header::ACCEPT).iter().filter_map(|accept| accept.to_str().ok())),
            };
            // Lines of JSON count their own rows in their last line. What the
            // other forms have no place for is said after them, to an asker
            // that takes trailers.
            let trailers = request.headers().get_all(hyper::header::TE).iter().any(|te| te.to_str().is_ok_and(|te| te.split(',').any(|te| te.trim().eq_ignore_ascii_case("trailers"))));
            let after = trailers && !form.says_what_went_wrong();
            // No more of a body is held than it may be long. One that says
            // it is too long is refused before any of it is held, and before
            // it is sent by a sender who waits to be told to (`Expect:
            // 100-continue`).
            let too_long = || unanswered(StatusCode::PAYLOAD_TOO_LARGE, "size", format!("the body may be {} bytes at most", limits.question_bytes));
            let said = request.headers().get(hyper::header::CONTENT_LENGTH).and_then(|length| length.to_str().ok()?.parse::<u64>().ok());
            if said.is_some_and(|said| said > limits.question_bytes as u64) {
                if !request.headers().contains_key(hyper::header::EXPECT) {
                    discard(std::pin::pin!(request.into_body())).await;
                }
                return Ok(too_long());
            }
            let body = match body_within(request.into_body(), limits.question_bytes).await {
                Ok(Some(body)) => body,
                Ok(None) => return Ok(too_long()),
                Err(err) => return Ok(unanswered(StatusCode::BAD_REQUEST, "request", err)),
            };
            let explain = path.ends_with("explain");
            let read = match of_attributes {
                true => Asked::of_attributes(&body, limits, path.ends_with("values")),
                false => asked(&body, limits, form != Form::Whole && !explain),
            };
            let mut asked = match read {
                Ok(asked) => asked,
                Err(why) => return Ok(unanswered(StatusCode::BAD_REQUEST, "request", why)),
            };
            // A reply sent in parts to a request of HTTP/1.0 has no end but
            // the connection's, so one that is cut short ends as a whole one
            // does. Lines of JSON say their end in their last line, a
            // Parquet file has its footer; CSV and an Arrow stream have
            // neither, and are not sent so.
            if !explain && version < hyper::Version::HTTP_11 && matches!(form, Form::Csv | Form::Arrow) {
                return Ok(unanswered(StatusCode::BAD_REQUEST, "request", NEEDS_HTTP_11));
            }
            // What is written out of a value wherever it is named is of the question's length as well.
            let long = asked.words().long();
            if long > limits.question_bytes && !asked.values.is_empty() {
                return Ok(unanswered(StatusCode::PAYLOAD_TOO_LARGE, "size", format!("the question may be {} bytes at most, and with its values written wherever it names them it is {long}", limits.question_bytes)));
            }
            asked.within.workspaces = may_ask_of;
            // The workspaces its words name: what a token is checked against, and what is
            // held to so many questions at once.
            let words_name = || match &asked.attributes {
                Some(attributes) => Ok(vec![crate::workspace_named(&attributes.reference()).to_string()]),
                None => engine.workspaces_asked(&asked.query),
            };
            let workspaces = match (tokens.is_some() || held_to.is_some()).then(words_name).transpose() {
                Ok(workspaces) => workspaces.unwrap_or_default(),
                Err(err) => return Ok(unanswered(StatusCode::BAD_REQUEST, "question", format!("{err:#}"))),
            };
            if let Some(tokens) = tokens {
                if let Err(why) = tokens.check_all(bearer.as_deref(), Right::Ask, workspaces.iter().map(String::as_str)) {
                    return Ok(denied(why));
                }
            }
            if explain {
                // A plan is made of the tables' versions and lists of files. Rows are read for it only where it
                // counts rows the indexes do not, as its question would read them while its plan is made: this
                // work is told what those are read by, and lets go of them when it is let go of.
                let within = asked.within.time.unwrap_or(Duration::MAX);
                let text = asked.query.clone();
                let plan = async move { engine.explained(asked.words(), asked.within.workspaces.as_deref()).await };
                return Ok(match tokio::time::timeout(within, endpoint.begin_asked(text, None, false, plan)).await {
                    Ok(Ok(Ok(plan))) => reply(StatusCode::OK, "text/plain", plan),
                    // A plan is of a question: why there is none is said as it is of the question,
                    // with the same status and the same kind. A plan is not counted as a question
                    // is, but one refused for its token is counted as a question so refused.
                    Ok(Ok(Err(why))) => {
                        if matches!(why, Unanswered::NotFor) {
                            served.refused.fetch_add(1, Relaxed);
                        }
                        not_answered(why)
                    }
                    Ok(Err(err)) => task_ended(err),
                    Err(_) => unanswered(StatusCode::GATEWAY_TIMEOUT, "time", "the plan was given up, as long as it might take"),
                });
            }
            let mut question = match endpoint.placed(&workspaces) {
                Ok(question) => question,
                Err(none) => return Ok(*none),
            };
            if form != Form::Whole {
                return Ok(streamed(&endpoint, question, asked, form, after, closing).await);
            }
            // One whose asker has gone is ended with the request, which is
            // let go of then. One that has run as long as it may is told so
            // by the threads it is answered on, or here.
            //
            // How the question ended is said once, by whichever comes to it
            // first, and it is counted as it was said: an answer is counted
            // as given only if it is the reply, and one made a moment after
            // its asker was told that the time was over is not. Writing the
            // answer out is of the question's time as reading its rows is.
            let limit = asked.within.time;
            let decided = Arc::new(AtomicBool::new(false));
            let deciding = decided.clone();
            #[cfg(test)]
            let writing_takes = *endpoint.writing_takes.lock().expect("a test's delay");
            let known = Known::of(&endpoint);
            let (knowing, counted) = (known.clone(), served.clone());
            let text = asked.query.clone();
            let ran = endpoint.begin_asked(text, Some(question.stands_aside()), false, async move {
                let in_time = |question: &Question| limit.is_none_or(|limit| question.began.elapsed() <= limit);
                let answer = crate::lanes::ASIDE.scope(question.stands_aside(), engine.run_known(asked.put(), asked.within.clone(), &|why| knowing.tell(&counted, why))).await;
                #[cfg(test)]
                std::thread::sleep(writing_takes.0);
                let written = |answer: &crate::Answer| match &asked.attributes {
                    Some(attributes) => attributes::told(attributes, answer, asked.within.bytes),
                    None => answer.to_json().map_err(Unanswered::Failed),
                };
                let answer = answer.and_then(|answer| match written(&answer) {
                    Ok(written) if in_time(&question) => Ok(written),
                    Ok(_) => Err(Unanswered::Time(limit.unwrap_or_default())),
                    Err(why) => Err(why),
                });
                question.came_to(&answer);
                #[cfg(test)]
                std::thread::sleep(writing_takes.1);
                if answer.is_ok() && !deciding.swap(true, Relaxed) {
                    question.answered();
                }
                answer
            });
            let mut ran = ran;
            let ran = match limit {
                Some(limit) => match tokio::time::timeout(limit.saturating_add(LATE), &mut ran).await {
                    Ok(ran) => ran,
                    // The answer was made in this moment and said to be the reply.
                    Err(_) if decided.swap(true, Relaxed) => ran.await,
                    // A failure the work knew before the time was over is
                    // told as itself: its reply was waiting for what the
                    // question held, which is no later than its time as
                    // the work counts it, and that is later than here.
                    Err(_) => Ok(Err(known.at_its_time(&served, limit))),
                },
                None => ran.await,
            };
            match ran {
                Ok(Ok(body)) => reply(StatusCode::OK, "application/json", body),
                Ok(Err(why)) => {
                    known.count(&served, &why);
                    not_answered(why)
                }
                Err(err) => task_ended(err),
            }
        }
        (_, mcp::PATH) if endpoint.mcp.served() => mcp::answer(endpoint.clone(), request.map(|body| body.map_err(Into::into).boxed_unsync())).await,
        _ => unanswered(StatusCode::NOT_FOUND, "request", "not found"),
    })
}

/// The most a part's request may be long beside the most a question's may:
/// for the versions of its tables and what its asker may read.
const BESIDE_A_QUESTION: usize = 256 << 10;

/// How long a request for a part may take to come once its head has, to the
/// last of its bytes. Its reader waits for the first of the reply a third of
/// this unless it is told otherwise ([`crate::asking::SILENT`]).
const COMES_WITHIN: Duration = Duration::from_secs(10);

/// What a request counts as at the least among those that are coming: about
/// what a connection takes that sends one.
const LEAST_OF_A_REQUEST: u64 = 32 << 10;

/// The most that requests which are coming may hold together, of a reader
/// told `told`: one of the longest there may be, `most` bytes, always has
/// room when no other is coming.
fn room_told(told: Option<u64>, most: usize) -> Option<u64> {
    told.map(|all| all.max(most as u64))
}

impl Served {
    /// Room for a request of `long` bytes that is to be read, among `most` of
    /// them all, where there is as much.
    fn room_for(self: &Arc<Self>, long: u64, most: Option<u64>) -> Option<RoomOfOne> {
        let takes = long.max(LEAST_OF_A_REQUEST);
        let more = |held: u64| Some(held + takes).filter(|all| most.is_none_or(|most| *all <= most));
        self.unopened.bytes.try_update(Relaxed, Relaxed, more).ok().map(|_| RoomOfOne(self.clone(), takes))
    }

    /// A request for a part is not let in: what is said to whoever sends it.
    /// Nothing more of it is read, and its connection is closed.
    fn not_let_in(&self, why: NotLetIn, status: StatusCode, kind: &str, said: impl std::fmt::Display) -> Response<Body> {
        self.unopened.refused[why as usize].fetch_add(1, Relaxed);
        unanswered(status, kind, said)
    }
}

/// A request to a reader that has peers which does not show that a peer
/// sent it.
fn not_a_peers(served: &Served) -> Response<Body> {
    served.parts_without_secret.fetch_add(1, Relaxed);
    unanswered(StatusCode::FORBIDDEN, "part", "this is said to a reader of this reader's deployment and to nobody else, and the request does not show that one sent it: the readers of a deployment are started with one secret (--peer-secret)")
}

/// A request at the readers' own path that [`crate::door`] does not let in.
fn shut(served: &Served, why: Shut) -> Response<Body> {
    match why {
        Shut::NotShown => not_a_peers(served),
        Shut::Over => {
            let apart = crate::shared::CLOCKS_APART.as_secs();
            let said = format!("the request was made half a minute or more before or after now by this reader's clock, or it was answered already: it is to be asked anew, and the clocks of two readers that answer each other's parts are no more than {apart} s apart");
            served.not_let_in(NotLetIn::Over, StatusCode::CONFLICT, "part", said)
        }
    }
}

/// Answer `request`, which is at [`crate::shared::WHO`] and asks for a part
/// of a question of another reader's. It is opened first ([`crate::door`]),
/// and from then on whatever is said of it is sealed for the reader that
/// sent it.
///
/// It shows by what it bears, before any of it is read, that a peer sends
/// one so long, and one alone is let in that bears the same. Whoever stands
/// between the two may still send another in its place, or end none of
/// those it is given to pass on. So it is let in by its length as well: no
/// longer than one may be, and where those that are coming hold no more
/// together than they may ([`Limits::peer_requests_bytes`]); and it has a
/// time to come in.
async fn a_part<B>(endpoint: &Arc<Endpoint>, peers: &crate::shared::Peers, request: Request<B>, closing: Option<(Closing, bool)>) -> Response<Body>
where
    B: hyper::body::Body<Data = Bytes> + Send + 'static,
    B::Error: Into<Box<dyn std::error::Error + Send + Sync>>,
{
    let (served, limits) = (&endpoint.served, &endpoint.limits);
    let most = limits.question_bytes.saturating_add(BESIDE_A_QUESTION);
    let too_long = || served.not_let_in(NotLetIn::Length, StatusCode::PAYLOAD_TOO_LARGE, "size", format!("the body may be {most} bytes at most"));
    let Some(long) = request.body().size_hint().exact() else {
        return served.not_let_in(NotLetIn::Length, StatusCode::LENGTH_REQUIRED, "request", "a request for a part says how long it is (content-length)");
    };
    // Nothing of a stranger's request is taken in.
    let (door, now) = (peers.door(), Instant::now());
    let given = match door.gave(&borne_once(request.headers(), crate::shared::PEER).unwrap_or_default(), long, now) {
        Ok(given) => given,
        Err(why) => return shut(served, why),
    };
    if long > most as u64 {
        return too_long();
    }
    let Some(room) = served.room_for(long, room_told(limits.peer_requests_bytes, most)) else {
        return served.not_let_in(NotLetIn::Room, StatusCode::SERVICE_UNAVAILABLE, "busy", "as many requests of other readers are coming as this reader has room for: ask again");
    };
    if let Err(why) = door.lets_in(&given, now) {
        return shut(served, why);
    }
    let within = endpoint.comes_within();
    let sealed = match tokio::time::timeout(within, body_into(Vec::with_capacity(long as usize), request.into_body(), long as usize)).await {
        Ok(Ok(Some(sealed))) => sealed,
        Ok(Ok(None)) => return too_long(),
        Ok(Err(err)) => return served.not_let_in(NotLetIn::Ended, StatusCode::BAD_REQUEST, "request", err),
        Err(_) => return served.not_let_in(NotLetIn::Late, StatusCode::REQUEST_TIMEOUT, "request", format!("the request had not come after {} s", within.as_secs_f64())),
    };
    let (asks, seals) = match door.opens(&given, &sealed) {
        Ok(opened) => opened,
        Err(why) => return shut(served, why),
    };
    drop(sealed);
    drop(room);
    let (mut head, body) = part_answered(endpoint, &asks, closing).await.into_parts();
    head.headers.insert(hyper::header::CONTENT_TYPE, hyper::header::HeaderValue::from_static(crate::shared::SEALED));
    let status = head.status;
    Response::from_parts(head, Sealing::of(body, seals, status).boxed_unsync())
}

/// The part that `asks`, a peer's request that was opened, asks for. It is
/// answered in the form a part has.
async fn part_answered(endpoint: &Arc<Endpoint>, asks: &[u8], closing: Option<(Closing, bool)>) -> Response<Body> {
    let served = &endpoint.served;
    let asked = match part_asked(asks, &endpoint.limits) {
        Ok(asked) => asked,
        Err(why) => return unanswered(StatusCode::BAD_REQUEST, "request", why),
    };
    // What is written out of a value wherever it is named is of the question's length as well.
    let (long, most) = (asked.words().long(), endpoint.limits.question_bytes);
    if long > most && !asked.values.is_empty() {
        return unanswered(StatusCode::PAYLOAD_TOO_LARGE, "size", format!("the question may be {most} bytes at most, and with its values written wherever it names them it is {long}"));
    }
    // It takes no place of the reader's own askers', nor one of its workspace's: its question has
    // its places at the reader it was asked of.
    let Some(question) = served.begin_part(endpoint.limits.parts_at_once) else {
        served.parts_refused.fetch_add(1, Relaxed);
        let mut response = unanswered(StatusCode::SERVICE_UNAVAILABLE, "busy", "as many parts of other readers' questions are being answered as may be at once: ask again");
        response.headers_mut().insert("retry-after", hyper::header::HeaderValue::from_static("1"));
        return response;
    };
    streamed(endpoint, question, asked, Form::Part, false, closing).await
}

/// How many threads requests are taken and answered on. What they do is
/// small: a request read, a question handed to the threads that answer it,
/// a reply's bytes sent. Two, so that one long reply is not in the way of
/// the next request.
pub const HTTP_THREADS: usize = 2;

/// Threads of the serving's own, ended wherever the serving ends: those
/// requests are taken on, and those that parts are answered on.
struct Side(Option<tokio::runtime::Runtime>);

impl Side {
    /// End them, and wait for it no longer than `within`.
    fn end(&mut self, within: Duration) {
        if let Some(threads) = self.0.take() {
            crate::joined::end(threads, within);
        }
    }
}

impl Drop for Side {
    fn drop(&mut self) {
        self.end(crate::joined::WITHIN);
    }
}

/// Answer on `listen`. Unless `ready_unread`, the tables' versions and lists
/// of files are read at once and the server says it is ready when they are:
/// a question may come before, and reads them itself. Returns when the
/// process is told to end and the answers under way have been sent.
///
/// The threads this is asked on are the ones questions are answered on.
/// Requests are taken on [`HTTP_THREADS`] others, started here, and parts of
/// other readers' questions are answered on others again, where the reader
/// was told that it has peers ([`crate::home`]).
pub async fn serve(endpoint: Arc<Endpoint>, listen: SocketAddr) -> Result<()> {
    serve_and_say(endpoint, listen, None).await
}

/// [`serve`], and where it listens said to `bound` once it does.
async fn serve_and_say(endpoint: Arc<Endpoint>, listen: SocketAddr, bound: Option<tokio::sync::oneshot::Sender<SocketAddr>>) -> Result<()> {
    let _ = endpoint.questions.set(tokio::runtime::Handle::current());
    endpoint.engine.answers_on(tokio::runtime::Handle::current());
    if !endpoint.ready_unread {
        let engine = endpoint.engine.clone();
        tokio::spawn(async move {
            let mut tries = 0u64;
            while let Err(err) = engine.read_tables().await {
                // Said once, and then once a minute.
                if tries % 60 == 0 {
                    eprintln!("not ready: the tables could not be read, and are read again each second: {err:#}");
                }
                tries += 1;
                tokio::time::sleep(std::time::Duration::from_secs(1)).await;
            }
        });
    }
    // A question is parsed here too, to see what a token may ask.
    let http = tokio::runtime::Builder::new_multi_thread().worker_threads(HTTP_THREADS).thread_name("siglake-http").thread_stack_size(crate::chains::STACK_BYTES).enable_all().build()?;
    let mut http = Side(Some(http));
    let _ = endpoint.taking.set(http.0.as_ref().expect("the threads").handle().clone());
    let engine = endpoint.engine.clone();
    let home = tokio::runtime::Handle::current();
    let mut parts = match endpoint.peers.get() {
        Some(_) => {
            let threads = *endpoint.parts_threads.get_or_init(|| crate::home::threads_for(None, home.metrics().num_workers()));
            Some(Side(Some(crate::home::for_parts(threads, home)?)))
        }
        None => None,
    };
    let parts_looked = parts.as_ref().and_then(|parts| parts.0.as_ref()).map(|parts| {
        let _ = endpoint.parts_on.set(parts.handle().clone());
        // None to spare, and never a reason to start the reader again: its own askers are answered.
        endpoint.parts_at_work.told(Threads { spare: 0, unwell: 0 });
        let engine = endpoint.engine.clone();
        endpoint.parts_at_work.begin(parts.handle().clone(), http.0.as_ref().expect("the threads").handle(), move |text| engine.workspaces_asked(text).unwrap_or_default())
    });
    let looked = endpoint.at_work.begin(tokio::runtime::Handle::current(), http.0.as_ref().expect("the threads").handle(), move |text| workspaces_named(&engine, text));
    let taking = http.0.as_ref().expect("the threads").spawn(take(endpoint, listen, bound));
    let told = taking.await??;
    drop((looked, parts_looked));
    // The time it may take to end is the answers', and what they leave of it.
    for side in std::iter::once(&mut http).chain(&mut parts) {
        side.end(LEAVE.saturating_sub(told.elapsed()).min(crate::joined::WITHIN));
    }
    Ok(())
}

/// Take connections on `listen` and answer what is asked on them, on the
/// threads this is begun on, until the process is told to end, and say when
/// it was. A connection is taken one way only
/// ([`listening::Listening::accepted`]), and one that cannot be taken does
/// not end this.
async fn take(endpoint: Arc<Endpoint>, listen: SocketAddr, bound: Option<tokio::sync::oneshot::Sender<SocketAddr>>) -> Result<Instant> {
    let mut listening = listening::Listening::on(listen).await?;
    eprintln!("siglake-query listening on {}", listening.at()?);
    // Whether that is loopback only is told from the address itself, as
    // it was bound, and not from how it was written.
    endpoint.allowed().listens_on(listening.at()?);
    for said in endpoint.allowed().said_at_start(BY_GET, WITHOUT_A_TOKEN) {
        eprintln!("{said}");
    }
    if let Some(bound) = bound {
        let _ = bound.send(listening.at()?);
    }
    let served = endpoint.served.clone();
    let open = GracefulShutdown::new();
    let mut told = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    loop {
        let stream = tokio::select! {
            stream = listening.accepted() => stream,
            _ = told.recv() => break,
        };
        let (endpoint, watcher) = (endpoint.clone(), open.watcher());
        tokio::spawn(async move {
            // A request is given the means to have its connection closed:
            // see [`watched`].
            let closing = Closing::default();
            let told = closing.clone();
            let service = service_fn(move |mut request: Request<Incoming>| {
                request.extensions_mut().insert(told.clone());
                let (endpoint, in_flight) = (endpoint.clone(), told.request());
                async move { handle(endpoint, request).await.map(|response| response.map(|body| Carried { body, _in_flight: in_flight })) }
            });
            let mut builder = Builder::new(TokioExecutor::new());
            builder.http2().timer(TokioTimer::new()).keep_alive_interval(Some(PING_EVERY)).keep_alive_timeout(PING_WITHIN).max_concurrent_streams(STREAMS);
            tokio::select! {
                _ = watcher.watch(builder.serve_connection(TokioIo::new(stream), service)) => {}
                // Let go of as it is, with what of a reply its asker did
                // not take: the connection is closed.
                _ = closing.0.close.notified() => {}
            }
        });
    }
    // No more connections are taken; each open one is closed once the
    // answer it waits for has been sent.
    drop(listening);
    let told = Instant::now();
    eprintln!("siglake-query told to end with {} questions under way", served.all_under_way());
    if tokio::time::timeout(LEAVE, open.shutdown()).await.is_err() {
        eprintln!("siglake-query ends with {} questions under way after {} s", served.all_under_way(), LEAVE.as_secs());
    }
    Ok(told)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::Value;

    /// A reader of no table: what is asked of it here is asked of rows SQL makes itself.
    pub(super) fn endpoint(limits: Limits) -> Arc<Endpoint> {
        endpoint_of(limits, crate::Options::default())
    }

    pub(super) fn endpoint_of(limits: Limits, options: crate::Options) -> Arc<Endpoint> {
        let engine = Engine::with_catalog(&[], &options, None).unwrap();
        Endpoint::new(Arc::new(engine), None, true, limits)
    }

    pub(super) async fn sent(endpoint: &Arc<Endpoint>, request: hyper::http::request::Builder, body: &str) -> (StatusCode, String) {
        let response = handle(endpoint.clone(), request.body(Full::new(Bytes::from(body.to_string()))).unwrap()).await.unwrap();
        let status = response.status();
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, String::from_utf8(body.to_vec()).unwrap())
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn the_tables_a_token_may_ask_of_are_listed() {
        let catalog = siglake::catalog::Catalog::memory();
        for name in ["other.logs", "acme.traces", "acme.logs"] {
            let table = siglake::catalog::TableName::parse(name).unwrap();
            assert!(catalog.swap(&table, None, "s3://bucket/tables/metadata/00001-a.metadata.json").await.unwrap());
        }
        let engine = Arc::new(Engine::with_catalog(&[], &crate::Options::default(), Some(catalog)).unwrap());
        let names = |reply: &str| -> Vec<String> {
            let reply: Value = serde_json::from_str(reply).unwrap();
            reply["tables"].as_array().unwrap().iter().map(|table| table["name"].as_str().unwrap().to_string()).collect()
        };
        // With no tokens: every table, in order, each said three ways.
        let open = Endpoint::new(engine.clone(), None, true, Limits::default());
        let (status, reply) = sent(&open, Request::get("/api/v1/tables"), "").await;
        assert_eq!((status, names(&reply)), (StatusCode::OK, vec!["acme.logs".to_string(), "acme.traces".to_string(), "other.logs".to_string()]));
        let reply: Value = serde_json::from_str(&reply).unwrap();
        assert_eq!(reply["tables"][1], json!({"name": "acme.traces", "workspace": "acme", "table": "traces"}));
        // With tokens: those of the workspaces the token may ask of.
        let path = std::env::temp_dir().join(format!("siglake-query-tokens-{}.json", std::process::id()));
        std::fs::write(
            &path,
            r#"{"tokens": [
                {"name": "dashboards", "token": "ask-acme", "ask": ["acme"]},
                {"name": "collector", "token": "send-acme", "send": ["acme"]},
                {"name": "operators", "token": "all of it", "send": ["*"], "ask": ["*"]}
            ]}"#,
        )
        .unwrap();
        let closed = Endpoint::new(engine, Some(Arc::new(Tokens::open(&path).unwrap())), true, Limits::default());
        let with = |token: &'static str| Request::get("/api/v1/tables").header("authorization", format!("Bearer {token}"));
        assert_eq!(sent(&closed, Request::get("/api/v1/tables"), "").await.0, StatusCode::UNAUTHORIZED);
        assert_eq!(sent(&closed, with("nobodys"), "").await.0, StatusCode::UNAUTHORIZED);
        let (status, reply) = sent(&closed, with("ask-acme"), "").await;
        assert_eq!((status, names(&reply)), (StatusCode::OK, vec!["acme.logs".to_string(), "acme.traces".to_string()]));
        let (status, reply) = sent(&closed, with("send-acme"), "").await;
        assert_eq!((status, names(&reply)), (StatusCode::OK, vec![]));
        let (status, reply) = sent(&closed, with("all of it"), "").await;
        assert_eq!((status, names(&reply).len()), (StatusCode::OK, 3));
        std::fs::remove_file(&path).unwrap();
    }

    /// A table says how long it keeps its rows where it was told to, as its
    /// newest version has it, and says that it does not where it was not.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_says_how_long_it_keeps_its_rows() {
        use siglake::iceberg::{Retention, TableOptions};
        let dir = std::env::temp_dir().join(format!("siglake-query-kept-for-{}", std::process::id()));
        let (at, _, mut table) = crate::short::tests::made_as(&dir, "logs", TableOptions::default()).await;
        let engine = Arc::new(Engine::with_catalog(&[("logs".to_string(), at)], &crate::Options::default(), None).unwrap());
        let open = Endpoint::new(engine.clone(), None, true, Limits::default());
        for (told, said) in [(None, Value::Null), (Some(Retention::For(Duration::from_secs(30 * 86_400))), json!(2_592_000)), (Some(Retention::Forever), json!(0)), (Some(Retention::Unsaid), Value::Null)] {
            if let Some(told) = told {
                assert!(table.set_retention(told).await.unwrap());
            }
            for name in ["logs", "default.logs"] {
                let (status, reply) = sent(&open, Request::get(format!("/api/v1/tables/{name}")), "").await;
                assert_eq!((status, serde_json::from_str::<Value>(&reply).unwrap()), (StatusCode::OK, json!({"name": name, "workspace": "default", "table": "logs", "retention_seconds": said})), "{told:?}");
            }
        }
        // One that is not there, and what is no name of a table.
        for name in ["log", "acme.logs", "a.b.c.d", "logs%22", "logs/retention", "", "logs%", "logs%2", "logs%+1", "logs%FF"] {
            let (status, reply) = sent(&open, Request::get(format!("/api/v1/tables/{name}")), "").await;
            assert_eq!((status, serde_json::from_str::<Value>(&reply).unwrap()["kind"].as_str()), (StatusCode::NOT_FOUND, Some("table")), "{name}: {reply}");
        }
        // With tokens it is of its workspace, whose name decides before
        // anything is looked for: nothing says whether the table is there.
        let path = std::env::temp_dir().join(format!("siglake-query-kept-tokens-{}.json", std::process::id()));
        std::fs::write(&path, r#"{"tokens": [{"name": "a", "token": "ask-own", "ask": ["default"]}, {"name": "b", "token": "ask-acme", "ask": ["acme"]}, {"name": "c", "token": "send", "send": ["default"]}, {"name": "d", "token": "all", "ask": ["*"]}]}"#).unwrap();
        let closed = Endpoint::new(engine, Some(Arc::new(Tokens::open(&path).unwrap())), true, Limits::default());
        for (token, name, status) in [
            ("ask-own", "logs", StatusCode::OK),
            ("all", "logs", StatusCode::OK),
            ("ask-own", "none", StatusCode::NOT_FOUND),
            ("ask-acme", "acme.logs", StatusCode::NOT_FOUND),
            ("ask-acme", "logs", StatusCode::FORBIDDEN),
            ("ask-acme", "none", StatusCode::FORBIDDEN),
            ("ask-own", "acme.logs", StatusCode::FORBIDDEN),
            ("send", "logs", StatusCode::FORBIDDEN),
            ("nobodys", "logs", StatusCode::UNAUTHORIZED),
            ("nobodys", "a.b.c.d", StatusCode::UNAUTHORIZED),
            ("ask-own", "a.b.c.d", StatusCode::NOT_FOUND),
        ] {
            let request = Request::get(format!("/api/v1/tables/{name}")).header("authorization", format!("Bearer {token}"));
            assert_eq!(sent(&closed, request, "").await.0, status, "{token}: {name}");
        }
        assert_eq!(sent(&closed, Request::get("/api/v1/tables/logs"), "").await.0, StatusCode::UNAUTHORIZED);
        std::fs::remove_file(&path).unwrap();
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// A name's letters are its own in the path too: a client says those a
    /// path has a use for by their numbers.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_is_told_of_whatever_the_letters_of_its_name() {
        let dir = std::env::temp_dir().join(format!("siglake-query-odd-names-{}", std::process::id()));
        let (at, _, _) = crate::short::tests::made(&dir, "logs").await;
        let odd = ["a/b", "a b", "50%", "%2F", "who?", "a#b&c=d+e", "stra\u{df}e", ".."];
        let names: Vec<&str> = odd.iter().copied().filter(|name| !name.contains('.')).collect();
        let tables: Vec<(String, String)> = names.iter().map(|name| (name.to_string(), at.clone())).collect();
        let endpoint = Endpoint::new(Arc::new(Engine::with_catalog(&tables, &crate::Options::default(), None).unwrap()), None, true, Limits::default());
        for name in odd {
            let (status, reply) = sent(&endpoint, Request::get(format!("{ONE_TABLE}{}", siglake_client::ask::in_a_path(name))), "").await;
            let reply: Value = serde_json::from_str(&reply).unwrap();
            match names.contains(&name) {
                true => assert_eq!((status, reply["name"].as_str()), (StatusCode::OK, Some(name)), "{reply}"),
                false => assert_eq!((status, reply["kind"].as_str()), (StatusCode::NOT_FOUND, Some("table")), "{name}: {reply}"),
            }
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// What one table says is read of the store, and of the catalog, each
    /// time it is asked: it takes a place among the questions, and no
    /// longer than one may take.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_is_told_of_in_a_questions_place_and_in_its_time() {
        // A catalog that takes the call and says nothing.
        let silent = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let catalog = || siglake::catalog::Catalog::postgres(&format!("postgres://siglake@127.0.0.1:{}/none", silent.local_addr().unwrap().port()));
        let of = |limits: Limits, held_to| Endpoint::held_to(Arc::new(Engine::with_catalog(&[], &crate::Options::default(), Some(catalog())).unwrap()), None, true, limits, held_to);
        let asks = |name: &str| Request::get(format!("{ONE_TABLE}{name}"));
        let endpoint = of(Limits { time: Some(Duration::from_millis(1500)), at_once: Some(1), ..Limits::default() }, None);
        let first = tokio::spawn({
            let (endpoint, asks) = (endpoint.clone(), asks("acme.logs"));
            async move { (Instant::now(), sent(&endpoint, asks, "").await) }
        });
        while metric(&endpoint, "siglake_query_questions_under_way") == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let response = handle(endpoint.clone(), asks("acme.logs").body(Full::new(Bytes::new())).unwrap()).await.unwrap();
        assert_eq!((response.status(), response.headers().get("retry-after").map(|after| after.as_bytes())), (StatusCode::SERVICE_UNAVAILABLE, Some(&b"1"[..])));
        assert_eq!(whole(&endpoint, r#"{"query": "select 1"}"#).await.0, StatusCode::SERVICE_UNAVAILABLE);
        let (began, (status, reply)) = first.await.unwrap();
        assert_eq!((status, serde_json::from_str::<Value>(&reply).unwrap()["kind"].as_str()), (StatusCode::GATEWAY_TIMEOUT, Some("time")), "{reply}");
        assert!(began.elapsed() < Duration::from_secs(20), "given up after {:?}", began.elapsed());
        settled(&endpoint).await;
        let counted = |what: &str| metric(&endpoint, &format!("siglake_query_questions{what}"));
        assert_eq!((counted("_under_way"), counted(""), counted("_failed"), counted("_refused"), counted("_out_of_time")), (0, 1, 1, 2, 1));

        // One workspace's place, which another's is not in the way of.
        let (path, held_to) = held_to("one-table", r#"{"workspaces": {"acme": {"questions_at_once": 1}}}"#);
        let endpoint = of(Limits { time: Some(Duration::from_millis(1500)), ..Limits::default() }, Some(held_to));
        let first = tokio::spawn({
            let (endpoint, asks) = (endpoint.clone(), asks("acme.logs"));
            async move { sent(&endpoint, asks, "").await.0 }
        });
        while metric(&endpoint, "siglake_query_questions_under_way") == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        let (status, reply) = sent(&endpoint, asks("acme.traces"), "").await;
        assert!(status == StatusCode::TOO_MANY_REQUESTS && reply.contains("\"busy\"") && reply.contains("acme"), "{status}: {reply}");
        assert_eq!(sent(&endpoint, asks("other.logs"), "").await.0, StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(first.await.unwrap(), StatusCode::GATEWAY_TIMEOUT);
        std::fs::remove_file(&path).unwrap();
    }

    /// A table whose store says nothing keeps a question's place no longer
    /// than a time of its own, which is less than a question's, and which a
    /// reader whose questions may take for ever has too. On a clock that is
    /// stepped: the ten seconds are the ones it is told, not waited for.
    #[tokio::test(start_paused = true)]
    async fn a_table_that_is_not_told_of_gives_its_place_back_before_a_question_would() {
        let dir = std::env::temp_dir().join(format!("siglake-query-one-table-time-{}", std::process::id()));
        let (at, _, _) = crate::short::tests::made(&dir, "logs").await;
        for (time, within) in [(Some(Duration::from_secs(300)), ONE_TABLE_TIME), (None, ONE_TABLE_TIME), (Some(Duration::from_millis(1500)), Duration::from_millis(1500))] {
            let engine = Arc::new(Engine::with_catalog(&[("logs".to_string(), at.clone())], &crate::Options::default(), None).unwrap());
            let endpoint = Endpoint::new(engine, None, true, Limits { time, at_once: Some(1), ..Limits::default() });
            // The table is being read, by one that the store does not answer: the next waits for that.
            let table = endpoint.engine.tables().remove(0).1;
            let _unanswered = table.reading().await;
            let asked = tokio::time::Instant::now();
            let (status, reply) = tokio::time::timeout(Duration::from_secs(3600), sent(&endpoint, Request::get(format!("{ONE_TABLE}logs")), "")).await.expect("told within an hour");
            assert_eq!((status, serde_json::from_str::<Value>(&reply).unwrap()["kind"].as_str()), (StatusCode::GATEWAY_TIMEOUT, Some("time")), "{reply}");
            let took = asked.elapsed();
            assert!(took >= within && took < within + Duration::from_secs(1), "given up after {took:?} where a question may take {time:?}");
            settled(&endpoint).await;
            let counted = |what: &str| metric(&endpoint, &format!("siglake_query_questions{what}"));
            assert_eq!((counted("_under_way"), counted(""), counted("_out_of_time")), (0, 1, 1));
        }
        std::fs::remove_dir_all(&dir).unwrap();
    }

    /// The status and the reply to a question whose answer is sent whole.
    async fn whole(endpoint: &Arc<Endpoint>, body: &str) -> (StatusCode, Value) {
        let (status, reply) = sent(endpoint, Request::post("/api/v1/sql"), body).await;
        (status, serde_json::from_str(&reply).unwrap_or_else(|err| panic!("{err}: {reply}")))
    }

    /// The status and the lines of a reply to a question asked a line at a time.
    pub(super) async fn lines(endpoint: &Arc<Endpoint>, body: &str) -> (StatusCode, Vec<Value>) {
        let (status, reply) = sent(endpoint, Request::post("/api/v1/sql").header("accept", "application/x-ndjson"), body).await;
        // Each line ends; a reply that is no answer is not in lines.
        assert_eq!(reply.ends_with('\n'), status == StatusCode::OK, "{reply}");
        (status, reply.lines().map(|line| serde_json::from_str(line).unwrap_or_else(|err| panic!("{err}: {line}"))).collect())
    }

    pub(super) fn metric(endpoint: &Endpoint, name: &str) -> u64 {
        let mut text = String::new();
        questions(&endpoint.served, &mut text);
        answered_for_peers(&endpoint.served, &mut text);
        text.lines().find_map(|line| line.strip_prefix(name)?.strip_prefix(' ')?.parse().ok()).unwrap_or_else(|| panic!("{name} in {text}"))
    }

    /// Wait until no question is under way. A question is counted as ended
    /// when the task that answers it lets go of it, which for one asked a
    /// line at a time is a moment after its last line has been read: on a
    /// machine of few cores the counters are read before that unless they
    /// are waited for.
    pub(super) async fn settled(endpoint: &Endpoint) {
        let began = Instant::now();
        while metric(endpoint, "siglake_query_questions_under_way") > 0 && began.elapsed() < Duration::from_secs(10) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    /// Wait until the questions hold nothing, after an answer. No answer
    /// is kept from its asker for what its question holds: that is given
    /// back as the question's tasks end, and the reader does not say that
    /// it is back when the answer arrives. So a test that goes on to hold
    /// that nothing is held, of the question after it, waits here first.
    ///
    /// What this holds of an answer is that what its question held comes
    /// back at all, within 20 s: a plan the reader never let go of would
    /// fail it, one it kept until a moment after the reply would not. No
    /// nearer bound is held here, because none can be without leaning on
    /// timing. The reader lets go of an answered question as the answer
    /// ends, and what the question holds then comes back as its tasks
    /// end, each when it next comes to a thread: on a runtime of several
    /// threads, as these tests run on, that is a matter of the turns the
    /// machine gives them. So "nothing is held when the answer has
    /// arrived" is so most times and not every time, and only how long
    /// it takes would tell a plan kept past the reply from one let go of
    /// with it. Nor does the reader promise anything nearer: an answer is
    /// not kept from its asker for it. What it does promise, that a reply
    /// which says a question failed is not sent before what the question
    /// held is back, is held exactly and with no wait by the tests of the
    /// failed questions; and what the end of a question does to its
    /// count is held with no clock but a paused one by the count's own
    /// tests ([`crate::held`]).
    pub(super) async fn given_back(endpoint: &Endpoint) {
        let began = Instant::now();
        while endpoint.engine.questions_memory() > 0 {
            assert!(began.elapsed() < Duration::from_secs(20), "{} bytes are held still after an answer", endpoint.engine.questions_memory());
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_answer_sent_whole_has_no_more_rows_than_it_may_and_says_when_it_was_cut() {
        let endpoint = endpoint(Limits { rows: Some(1000), ..Limits::default() });
        let numbers = |most: u64, body: &str| format!(r#"{{"query": "select value from generate_series(1, {most})"{body}}}"#);
        let asked = |status: StatusCode, reply: &Value| (status, reply["row_count"].as_u64().unwrap(), reply["rows"].as_array().unwrap().len(), reply["truncated"].as_bool().unwrap());
        let (status, reply) = whole(&endpoint, &numbers(5000, "")).await;
        assert_eq!(asked(status, &reply), (StatusCode::OK, 1000, 1000, true), "{reply}");
        assert_eq!(reply["columns"], json!(["value"]));
        assert!(reply["stats"]["elapsed_ms"].as_f64().is_some());
        // As many rows as it may have and no more to come: not cut.
        let (status, reply) = whole(&endpoint, &numbers(1000, "")).await;
        assert_eq!(asked(status, &reply), (StatusCode::OK, 1000, 1000, false));
        // A question may ask for fewer than the server gives, not for more.
        let (status, reply) = whole(&endpoint, &numbers(5000, r#", "max_rows": 10"#)).await;
        assert_eq!(asked(status, &reply), (StatusCode::OK, 10, 10, true));
        let (status, reply) = whole(&endpoint, &numbers(5000, r#", "max_rows": 4000"#)).await;
        assert_eq!(asked(status, &reply), (StatusCode::OK, 1000, 1000, true));
        // None of them: the columns alone, and whether there is a row at all.
        let (status, reply) = whole(&endpoint, &numbers(5000, r#", "max_rows": 0"#)).await;
        assert_eq!(asked(status, &reply), (StatusCode::OK, 0, 0, true));
        assert_eq!(reply["columns"], json!(["value"]));
        // What the question counts is not what it answers with.
        let (status, reply) = whole(&endpoint, r#"{"query": "select count(*) as n from generate_series(1, 5000)"}"#).await;
        assert_eq!((status, &reply["rows"], &reply["truncated"]), (StatusCode::OK, &json!([{"n": 5000}]), &json!(false)));
        assert_eq!((metric(&endpoint, "siglake_query_questions"), metric(&endpoint, "siglake_query_questions_failed")), (6, 0));
        // A column with no value in a row is left out of the row; a plan may be asked for in SQL too.
        let (status, reply) = whole(&endpoint, r#"{"query": "select 1 as a, cast(null as bigint) as b, 'x' as c"}"#).await;
        assert_eq!((status, &reply["columns"], &reply["rows"]), (StatusCode::OK, &json!(["a", "b", "c"]), &json!([{"a": 1, "c": "x"}])));
        let (status, reply) = whole(&endpoint, r#"{"query": "explain select 1"}"#).await;
        assert_eq!((status, &reply["columns"]), (StatusCode::OK, &json!(["plan_type", "plan"])), "{reply}");
        // With no most of the server's, the question's own.
        let endpoint = super::tests::endpoint(Limits { rows: None, ..Limits::default() });
        let (status, reply) = whole(&endpoint, &numbers(120_000, "")).await;
        assert_eq!(asked(status, &reply), (StatusCode::OK, 120_000, 120_000, false));
    }

    /// An answer sent whole is counted as it is sent, to the byte, and one
    /// of more is refused: whether its rows are long, or are short and say
    /// long names. Sent as its rows are read it has no most.
    #[tokio::test(flavor = "multi_thread")]
    async fn an_answer_sent_whole_of_more_bytes_than_it_may_be_is_refused() {
        // A hundred rows of 1,008 bytes, what stands between them, and the list's own two.
        const MOST: usize = 100 * 1_008 + 99 + 2;
        let endpoint = endpoint(Limits { rows: None, answer_bytes: Some(MOST), ..Limits::default() });
        let texts = |rows: usize| format!(r#"{{"query": "select repeat('x', 1000) as s from generate_series(1, {rows})"}}"#);
        let names = |rows: usize| format!(r#"{{"query": "select 1 as {} from generate_series(1, {rows})"}}"#, "n".repeat(1_002));
        for asks in [&texts as &dyn Fn(usize) -> String, &names] {
            let (status, reply) = whole(&endpoint, &asks(100)).await;
            assert_eq!((status, reply["row_count"].as_u64(), serde_json::to_string(&reply["rows"]).unwrap().len()), (StatusCode::OK, Some(100), MOST));
            for more in [101, 20_000] {
                let (status, reply) = whole(&endpoint, &asks(more)).await;
                assert_eq!((status, reply["kind"].as_str()), (StatusCode::INSUFFICIENT_STORAGE, Some("memory")), "{more} rows");
                let said = reply["error"].as_str().unwrap();
                assert!(said.contains(&format!("{MOST} bytes")) && said.contains("application/x-ndjson"), "{said}");
            }
            // The rows it may have are counted first: one cut at them is within its bytes.
            let (status, reply) = whole(&endpoint, &asks(20_000).replace("\"}", "\", \"max_rows\": 100}")).await;
            assert_eq!((status, reply["row_count"].as_u64(), reply["truncated"].as_bool()), (StatusCode::OK, Some(100), Some(true)));
            let (status, said) = lines(&endpoint, &asks(20_000)).await;
            assert_eq!((status, said.last().unwrap()["row_count"].as_u64()), (StatusCode::OK, Some(20_000)));
        }
        settled(&endpoint).await;
        assert_eq!((metric(&endpoint, "siglake_query_questions"), metric(&endpoint, "siglake_query_questions_failed"), metric(&endpoint, "siglake_query_questions_out_of_memory")), (10, 4, 4));
        // The reading for a refused one has ended.
        given_back(&endpoint).await;
        // What is counted is all of an answer, which is read in batches of
        // 8,192 rows: three that are each less than it may be, and just as
        // much together, and with one row more.
        const THREE: usize = 20_000 * 1_008 + 19_999 + 2;
        let endpoint = super::tests::endpoint(Limits { rows: None, answer_bytes: Some(THREE), ..Limits::default() });
        for asks in [&texts as &dyn Fn(usize) -> String, &names] {
            let (status, reply) = whole(&endpoint, &asks(20_000)).await;
            assert_eq!((status, reply["row_count"].as_u64(), serde_json::to_string(&reply["rows"]).unwrap().len()), (StatusCode::OK, Some(20_000), THREE));
            let (status, reply) = whole(&endpoint, &asks(20_001)).await;
            assert_eq!((status, reply["kind"].as_str()), (StatusCode::INSUFFICIENT_STORAGE, Some("memory")), "{reply}");
        }
        // With no most of the server's there is none.
        let endpoint = super::tests::endpoint(Limits { answer_bytes: None, ..Limits::default() });
        let (status, reply) = whole(&endpoint, &texts(20_000)).await;
        assert_eq!((status, reply["row_count"].as_u64()), (StatusCode::OK, Some(20_000)));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_that_has_run_as_long_as_it_may_is_given_up() {
        let long = r#""query": "select sum(value % 7) as n from generate_series(1, 1000000000)""#;
        let endpoint = endpoint(Limits { time: Some(Duration::from_millis(80)), ..Limits::default() });
        let began = Instant::now();
        let (status, reply) = whole(&endpoint, &format!("{{{long}}}")).await;
        assert_eq!((status, reply["kind"].as_str()), (StatusCode::GATEWAY_TIMEOUT, Some("time")), "{reply}");
        assert!(reply["error"].as_str().unwrap().contains("80 ms"), "{reply}");
        assert!(began.elapsed() < Duration::from_secs(5), "given up after {:?}", began.elapsed());
        // A question may ask for less time than the server gives, not for more.
        let (status, reply) = whole(&endpoint, &format!(r#"{{{long}, "timeout_ms": 20}}"#)).await;
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
        assert!(reply["error"].as_str().unwrap().contains("20 ms"), "{reply}");
        let (status, reply) = whole(&endpoint, &format!(r#"{{{long}, "timeout_ms": 60000}}"#)).await;
        assert_eq!(status, StatusCode::GATEWAY_TIMEOUT);
        assert!(reply["error"].as_str().unwrap().contains("80 ms"), "{reply}");
        // Asked a line at a time: told so with the status while no row has been sent.
        let (status, said) = lines(&endpoint, &format!("{{{long}}}")).await;
        assert_eq!((status, said.len(), said[0]["kind"].as_str()), (StatusCode::GATEWAY_TIMEOUT, 1, Some("time")), "{said:?}");
        settled(&endpoint).await;
        assert_eq!((metric(&endpoint, "siglake_query_questions_failed"), metric(&endpoint, "siglake_query_questions_out_of_time"), metric(&endpoint, "siglake_query_questions_under_way")), (4, 4, 0));
        // And the reader answers the next.
        let (status, reply) = whole(&endpoint, r#"{"query": "select 1 as one"}"#).await;
        assert_eq!((status, &reply["rows"]), (StatusCode::OK, &json!([{"one": 1}])));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn what_a_question_given_up_held_is_given_back_before_its_asker_is_told() {
        let endpoint = endpoint_of(Limits { rows: None, ..Limits::default() }, crate::Options { questions_memory_bytes: 8 << 20, ..crate::Options::default() });
        let apart = |most: u64| format!(r#"{{"query": "select count(distinct value % {most}) as n from generate_series(1, {most})"}}"#);
        // Rows at once from the first half, and a second half that needs
        // more than it may hold: given up after rows have been sent, or
        // before, as its tasks come to their threads. Either way nothing is
        // held when its asker has been told. (A question that fails after
        // rows were sent, every time: in the test of the wait, below.)
        let late = r#"{"query": "select value as n from generate_series(1, 100000) union all select count(distinct value % 50000000) as n from generate_series(1, 50000000)"}"#;
        // Many times over: what a question held comes back as its tasks
        // end, each when it next comes to a thread, and that may be before
        // anyone looks. Every reply is held to it.
        for round in 0..10 {
            // Sent whole: nothing is held when the reply has arrived.
            let (status, reply) = whole(&endpoint, &apart(50_000_000)).await;
            assert_eq!((status, reply["kind"].as_str(), endpoint.engine.questions_memory()), (StatusCode::INSUFFICIENT_STORAGE, Some("memory"), 0), "round {round}: {reply}");
            // So the next question, asked the moment the reply arrived, is
            // not refused for what that one held.
            let (status, reply) = whole(&endpoint, &apart(1000)).await;
            assert_eq!((status, &reply["rows"]), (StatusCode::OK, &json!([{"n": 1000}])), "round {round}: {reply}");
            given_back(&endpoint).await;
            // A line at a time, given up before any row and after some.
            let (status, said) = lines(&endpoint, &apart(50_000_000)).await;
            assert_eq!((status, said[0]["kind"].as_str(), endpoint.engine.questions_memory()), (StatusCode::INSUFFICIENT_STORAGE, Some("memory"), 0), "round {round}: {said:?}");
            let (_, said) = lines(&endpoint, late).await;
            let last = said.last().unwrap();
            assert_eq!((last["kind"].as_str(), last.get("row_count"), endpoint.engine.questions_memory()), (Some("memory"), None, 0), "round {round}: {last}");
            let (status, said) = lines(&endpoint, &apart(1000)).await;
            assert_eq!((status, &said[1]["rows"]), (StatusCode::OK, &json!([{"n": 1000}])), "round {round}: {said:?}");
            given_back(&endpoint).await;
        }
        // Nothing is on its way back, and no wait was given up.
        settled(&endpoint).await;
        let told = super::prometheus(&endpoint.engine, &endpoint.served, true, false);
        assert!(told.contains("siglake_query_questions_memory_returning_bytes 0\n") && told.contains("siglake_query_questions_memory_not_back 0\n") && told.contains("siglake_query_questions_memory_replies_waited "), "{told}");
        let waited = endpoint.engine.memory_waited();
        assert_eq!((endpoint.engine.questions_memory_returning(), waited.not_back), (0, 0), "{waited:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_answer_is_not_kept_from_its_asker_for_what_its_question_holds() {
        // No most for what questions hold: it is counted all the same.
        let endpoint = endpoint(Limits { rows: Some(1000), ..Limits::default() });
        // Groups held to be counted, of which the first thousand are the
        // answer: the reading is let go of with the rest of them, as it is
        // behind a LIMIT. And an answer read to its last row.
        let groups = r#"{"query": "select value % 300007 as k, count(*) as n from generate_series(1, 1000000) group by 1"}"#;
        let first = r#"{"query": "select value % 300007 as k, count(*) as n from generate_series(1, 1000000) group by 1 limit 10"}"#;
        let every = r#"{"query": "select count(distinct value % 1000) as n from generate_series(1, 100000)"}"#;
        for round in 0..3 {
            let (status, reply) = whole(&endpoint, groups).await;
            assert_eq!((status, reply["row_count"].as_u64(), reply["truncated"].as_bool()), (StatusCode::OK, Some(1000), Some(true)), "round {round}");
            let (status, said) = lines(&endpoint, &groups.replace("\"}", "\", \"max_rows\": 1000}")).await;
            let last = said.last().unwrap();
            assert_eq!((status, &last["row_count"], &last["truncated"]), (StatusCode::OK, &json!(1000), &json!(true)), "round {round}: {last}");
            for asked in [first, every] {
                let (status, reply) = whole(&endpoint, asked).await;
                assert_eq!((status, reply["truncated"].as_bool()), (StatusCode::OK, Some(false)), "round {round}: {asked}");
                let (status, said) = lines(&endpoint, asked).await;
                assert_eq!((status, &said.last().unwrap()["truncated"]), (StatusCode::OK, &json!(false)), "round {round}: {asked}");
            }
        }
        // No reply waited: what the questions held is given back a moment
        // after the last reply.
        let waited = endpoint.engine.memory_waited();
        assert_eq!((waited.replies, waited.seconds, waited.not_back), (0, 0.0, 0), "{waited:?}");
        let given_up = Instant::now();
        while endpoint.engine.questions_memory() > 0 && given_up.elapsed() < Duration::from_secs(10) {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!((endpoint.engine.questions_memory(), endpoint.engine.questions_memory_returning()), (0, 0));
        assert!(endpoint.engine.questions_memory_peak() > 1 << 20, "{}", endpoint.engine.questions_memory_peak());
    }

    /// By a clock the test steps: what is waited is the wait, on whatever
    /// machine and however busy it is.
    #[tokio::test(start_paused = true)]
    async fn a_reply_waits_for_what_its_question_holds_whatever_it_failed_for_and_not_past_its_time() {
        use tokio::time::Instant;
        let endpoint = endpoint_of(Limits { rows: None, ..Limits::default() }, crate::Options { questions_memory_bytes: 8 << 20, ..crate::Options::default() });
        // More to tell apart than questions may hold; a number divided by
        // nothing, which is found as the rows are worked out and is not for
        // want of memory; and one divided by nothing in its hundred
        // thousandth row, after rows of the answer have been sent.
        let apart = r#"{"query": "select count(distinct value % 50000000) as n from generate_series(1, 50000000)"}"#;
        let divided = r#"{"query": "select 10 / (value - 5) as n from generate_series(1, 10)"}"#;
        let late = r#"{"query": "select 10 / (100000 - value) as n from generate_series(1, 200000)"}"#;
        // A task of each question that is slow to end: it holds a megabyte
        // of what the question held until 300 ms after the reader has let
        // go of the question.
        let slow = Duration::from_millis(300);
        let as_long = |began: Instant| (slow..slow + Duration::from_millis(100)).contains(&began.elapsed());
        *endpoint.engine.held_after.lock().unwrap() = Some((1 << 20, slow));
        let mut replies = 0;
        for (asked, told, kind) in [(apart, StatusCode::INSUFFICIENT_STORAGE, "memory"), (divided, StatusCode::BAD_REQUEST, "question")] {
            // The reply comes when that is given back, and a wait is counted for it.
            let began = Instant::now();
            let (status, reply) = whole(&endpoint, asked).await;
            replies += 1;
            assert_eq!((status, reply["kind"].as_str(), endpoint.engine.questions_memory(), endpoint.engine.memory_waited().replies), (told, Some(kind), 0, replies), "{reply}");
            assert!(as_long(began), "{kind}: told after {:?}", began.elapsed());
            // A line at a time, the same.
            let began = Instant::now();
            let (status, said) = lines(&endpoint, asked).await;
            replies += 1;
            assert_eq!((status, said[0]["kind"].as_str(), endpoint.engine.questions_memory(), endpoint.engine.memory_waited().replies), (told, Some(kind), 0, replies), "{said:?}");
            assert!(as_long(began), "{kind}: told after {:?}", began.elapsed());
        }
        // After rows were sent: the last line says why, and comes when what the question held is back.
        let began = Instant::now();
        let (status, said) = lines(&endpoint, late).await;
        replies += 1;
        let last = said.last().unwrap();
        assert_eq!((status, last["kind"].as_str(), last.get("row_count"), endpoint.engine.questions_memory(), endpoint.engine.memory_waited().replies), (StatusCode::OK, Some("question"), None, 0, replies), "{last}");
        assert!(said.len() > 2 && as_long(began), "{} lines, the last after {:?}", said.len(), began.elapsed());
        let waited = endpoint.engine.memory_waited();
        assert!((waited.seconds - 5.0 * slow.as_secs_f64()).abs() < slow.as_secs_f64() / 2.0 && waited.not_back == 0, "{waited:?}");
        let told = super::prometheus(&endpoint.engine, &endpoint.served, true, false);
        assert!(told.contains("siglake_query_questions_memory_replies_waited 5\n"), "{told}");
        // Held for longer than the question may take: the reply waits until
        // the question's time is over and no longer, and says what the
        // question was given up for, not that its time is over.
        *endpoint.engine.held_after.lock().unwrap() = Some((1 << 20, Duration::from_secs(6)));
        let (limit, timed) = (Duration::from_secs(1), apart.replace("\"}", "\", \"timeout_ms\": 1000}"));
        let began = Instant::now();
        let (status, reply) = whole(&endpoint, &timed).await;
        assert_eq!((status, reply["kind"].as_str()), (StatusCode::INSUFFICIENT_STORAGE, Some("memory")), "after {:?}: {reply}", began.elapsed());
        assert!((limit..limit + LATE).contains(&began.elapsed()), "told after {:?}", began.elapsed());
        let began = Instant::now();
        let (status, said) = lines(&endpoint, &timed).await;
        assert_eq!((status, said[0]["kind"].as_str()), (StatusCode::INSUFFICIENT_STORAGE, Some("memory")), "after {:?}: {said:?}", began.elapsed());
        assert!((limit..limit + LATE).contains(&began.elapsed()), "told after {:?}", began.elapsed());
        // Those waits are counted, and are not questions whose memory was
        // too long in coming back; what they hold is on its way back still.
        let waited = endpoint.engine.memory_waited();
        assert_eq!((waited.replies, waited.not_back), (7, 0), "{waited:?}");
        assert!(endpoint.engine.questions_memory_returning() >= 2 << 20 && endpoint.engine.questions_memory() >= 2 << 20);
        *endpoint.engine.held_after.lock().unwrap() = None;
        // One asked now is answered, with no wait: nothing waits for them.
        let began = Instant::now();
        let (status, reply) = whole(&endpoint, r#"{"query": "select count(distinct value % 1000) as n from generate_series(1, 100000)"}"#).await;
        assert_eq!((status, &reply["rows"]), (StatusCode::OK, &json!([{"n": 1000}])), "{reply}");
        assert!(began.elapsed() < Duration::from_millis(100) && endpoint.engine.questions_memory_returning() >= 2 << 20, "answered after {:?}", began.elapsed());
        let given_up = Instant::now();
        while endpoint.engine.questions_memory() > 0 && given_up.elapsed() < Duration::from_secs(10) {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
        assert_eq!((endpoint.engine.questions_memory(), endpoint.engine.questions_memory_returning(), endpoint.engine.memory_waited().not_back), (0, 0, 0));
        settled(&endpoint).await;
        assert_eq!((metric(&endpoint, "siglake_query_questions"), metric(&endpoint, "siglake_query_questions_out_of_memory"), metric(&endpoint, "siglake_query_questions_out_of_time")), (8, 4, 0));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn why_there_is_no_answer_is_told_to_a_caller_that_let_go_of_the_wait_and_asks_again() {
        use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
        let endpoint = endpoint(Limits::default());
        // A number divided by nothing, found as the first rows are worked out.
        let mut rows = endpoint.engine.rows_within("select 10 / (value - 5) as n from generate_series(1, 10)", crate::Within::default()).await.unwrap();
        // What a task of the question that is slow to end holds of it.
        let pool: Arc<dyn MemoryPool> = rows.mine.own();
        let step = MemoryConsumer::new("a task that is slow to end").register(&pool);
        step.grow(1 << 20);
        // Why there is no answer is kept while that is waited for. A caller that lets go of the wait
        assert!(tokio::time::timeout(Duration::from_millis(200), rows.next()).await.is_err());
        assert_eq!((endpoint.engine.memory_waited().replies, endpoint.engine.questions_memory_returning()), (1, 1 << 20));
        // and asks again is told it, when what the question held is back,
        let slow = Duration::from_millis(200);
        let ending = tokio::spawn(async move {
            tokio::time::sleep(slow).await;
            drop(step);
        });
        let began = Instant::now();
        let told = rows.next().await;
        assert!(matches!(told, Some(Err(Unanswered::Question(_)))), "{:?}", told.map(|told| told.map(|rows| rows.num_rows())));
        assert!(began.elapsed() >= slow - Duration::from_millis(20) && endpoint.engine.questions_memory() == 0, "told after {:?}", began.elapsed());
        ending.await.unwrap();
        // and is told it once: it was one reply's wait, and the answer has ended.
        assert!(rows.next().await.is_none());
        let waited = endpoint.engine.memory_waited();
        assert!(waited.replies == 1 && waited.seconds >= 0.35 && waited.not_back == 0, "{waited:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_caller_that_lets_go_of_the_wait_and_asks_again_waits_no_longer_than_one_wait() {
        use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
        let endpoint = endpoint(Limits::default());
        // A question with no time of its own, that fails as its first rows are worked out,
        let mut rows = endpoint.engine.rows_within("select 10 / (value - 5) as n from generate_series(1, 10)", crate::Within::default()).await.unwrap();
        // and a task of it that does not end, with what it holds.
        let pool: Arc<dyn MemoryPool> = rows.mine.own();
        let step = MemoryConsumer::new("a task that does not end").register(&pool);
        step.grow(1 << 20);
        // Its caller lets go of the wait each second and asks again: told why there is no answer when one wait
        // would have been given up, counted from the first.
        let began = tokio::time::Instant::now();
        let mut let_go = 0;
        let told = loop {
            match tokio::time::timeout(Duration::from_secs(1), rows.next()).await {
                Ok(told) => break told,
                Err(_) => let_go += 1,
            }
            assert!(let_go <= crate::held::BACK_WITHIN.as_secs(), "the wait was begun anew each time it was asked for");
        };
        assert!(matches!(told, Some(Err(Unanswered::Question(_)))), "{:?}", told.map(|told| told.map(|rows| rows.num_rows())));
        let waited = endpoint.engine.memory_waited();
        assert_eq!((began.elapsed().as_secs(), waited.replies, waited.not_back), (crate::held::BACK_WITHIN.as_secs(), 1, 1), "let go of {let_go} times: {waited:?}");
        assert!(rows.next().await.is_none());
        drop(step);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_whose_reply_waits_holds_its_place_until_what_it_held_is_back() {
        let endpoint = endpoint(Limits { at_once: Some(1), ..Limits::default() });
        // A number divided by nothing, and a task of the question that is slow to end: it holds a megabyte of
        // what the question held until the test says that it has ended: no clock decides what is seen.
        *endpoint.engine.held_after.lock().unwrap() = Some((1 << 20, Duration::from_secs(3600)));
        let began = Instant::now();
        let first = tokio::spawn({
            let endpoint = endpoint.clone();
            async move { whole(&endpoint, r#"{"query": "select 10 / (value - 5) as n from generate_series(1, 10)"}"#).await }
        });
        // It has failed, and its reply waits: it is under way still, with its place and what it holds.
        while endpoint.engine.memory_waited().replies == 0 {
            assert!(began.elapsed() < Duration::from_secs(10), "no reply waited");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert_eq!((metric(&endpoint, "siglake_query_questions_under_way"), endpoint.engine.questions_memory_returning()), (1, 1 << 20));
        // One more is told to come back, whichever way it asks,
        for accept in [None, Some("application/x-ndjson")] {
            let request = accept.into_iter().fold(Request::post("/api/v1/sql"), |request, accept| request.header("accept", accept));
            let (status, reply) = sent(&endpoint, request, r#"{"query": "select 1 as one"}"#).await;
            assert!(status == StatusCode::SERVICE_UNAVAILABLE && reply.contains(r#""kind":"busy""#), "{status}: {reply}");
        }
        // Its asker is told nothing meanwhile;
        let waited = Duration::from_millis(50);
        tokio::time::sleep(waited).await;
        assert!(!first.is_finished(), "told while what the question held was held still");
        // and when what the first held is back its asker is told why it failed, and its place is free.
        endpoint.engine.held_no_longer.notify_one();
        let (status, reply) = first.await.unwrap();
        assert_eq!((status, reply["kind"].as_str(), endpoint.engine.questions_memory()), (StatusCode::BAD_REQUEST, Some("question"), 0), "{reply}");
        *endpoint.engine.held_after.lock().unwrap() = None;
        let (status, reply) = whole(&endpoint, r#"{"query": "select 1 as one"}"#).await;
        assert_eq!((status, &reply["rows"]), (StatusCode::OK, &json!([{"one": 1}])), "{reply}");
        // The wait is of the question's time, as the reader counts it.
        settled(&endpoint).await;
        assert_eq!((metric(&endpoint, "siglake_query_questions"), metric(&endpoint, "siglake_query_questions_failed"), metric(&endpoint, "siglake_query_questions_refused")), (2, 1, 2));
        assert!(endpoint.served.nanos.load(Relaxed) as f64 / 1e9 >= waited.as_secs_f64(), "{} ns", endpoint.served.nanos.load(Relaxed));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_that_needs_more_than_questions_may_hold_is_given_up() {
        let endpoint = endpoint_of(Limits::default(), crate::Options { questions_memory_bytes: 8 << 20, ..crate::Options::default() });
        // Fifty million numbers to tell apart are more than 8 MiB; a
        // thousand are not. They are told apart by their remainders, which
        // come in no order. The numbers themselves come in order, and where
        // DataFusion's plan keeps that order, as it does on a machine of
        // two cores, it tells them apart as they come and holds next to
        // nothing: the question then needs no more than it may hold, and
        // is answered.
        let apart = |most: u64| format!(r#"{{"query": "select count(distinct value % {most}) as n from generate_series(1, {most})"}}"#);
        let (status, reply) = whole(&endpoint, &apart(50_000_000)).await;
        assert_eq!((status, reply["kind"].as_str()), (StatusCode::INSUFFICIENT_STORAGE, Some("memory")), "{reply}");
        let (status, said) = lines(&endpoint, &apart(50_000_000)).await;
        assert_eq!((status, said.len(), said[0]["kind"].as_str()), (StatusCode::INSUFFICIENT_STORAGE, 1, Some("memory")), "{said:?}");
        // What the parts of a question given up still hold is given back
        // as they end, which is not at once: its reply waited for that.
        assert_eq!(endpoint.engine.questions_memory(), 0);
        // The most they held is remembered, and is within what they might.
        let (limit, peak) = (endpoint.engine.questions_memory_limit(), endpoint.engine.questions_memory_peak());
        assert!(limit == 8 << 20 && peak > 0 && peak <= limit, "{peak} of {limit}");
        let told = super::prometheus(&endpoint.engine, &endpoint.served, true, false);
        assert!(told.contains(&format!("siglake_query_questions_memory_limit_bytes {limit}\n")) && told.contains(&format!("siglake_query_questions_memory_peak_bytes {peak}\n")), "{told}");
        let (status, reply) = whole(&endpoint, &apart(1000)).await;
        assert_eq!((status, &reply["rows"]), (StatusCode::OK, &json!([{"n": 1000}])), "{reply}");
        // An answer is not kept for what its question holds: that is back
        // as its tasks end, which this waits for.
        given_back(&endpoint).await;
        settled(&endpoint).await;
        assert_eq!((metric(&endpoint, "siglake_query_questions"), metric(&endpoint, "siglake_query_questions_failed"), metric(&endpoint, "siglake_query_questions_out_of_memory"), metric(&endpoint, "siglake_query_questions_out_of_time")), (3, 2, 2, 0));
        // With no most, the same question is answered.
        let unheld = super::tests::endpoint(Limits::default());
        let (status, reply) = whole(&unheld, &apart(3_000_000)).await;
        assert_eq!((status, &reply["rows"]), (StatusCode::OK, &json!([{"n": 3_000_000}])), "{reply}");
        assert!(unheld.engine.questions_memory_limit() == 0 && unheld.engine.questions_memory_peak() > 8 << 20, "{}", unheld.engine.questions_memory_peak());
    }

    /// Values sent beside a question, in each form of its answer, of its plan
    /// and of a refusal.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_is_asked_with_values_beside_it() {
        let endpoint = endpoint(Limits { question_bytes: 10_000, ..Limits::default() });
        let body = |sql: &str, values: Value| serde_json::json!({"query": sql, "values": values, "max_rows": 5, "timeout_ms": 60_000}).to_string();
        let sharp = "o'neil'; drop table made; -- /* \0 $1 \\";
        let asks = body("select value, $1 as said, $2 as n from range(0, 9) where value >= $2 and value < $3 order by value", serde_json::json!([sharp, 3, 5]));
        let rows = serde_json::json!([{"value": 3, "said": sharp, "n": 3}, {"value": 4, "said": sharp, "n": 3}]);
        let (status, reply) = whole(&endpoint, &asks).await;
        assert_eq!((status, &reply["rows"]), (StatusCode::OK, &rows), "{reply}");
        let (status, said) = lines(&endpoint, &asks).await;
        assert_eq!((status, &said[1]["rows"]), (StatusCode::OK, &rows), "{said:?}");
        for accept in ["text/csv", "application/vnd.apache.parquet", "application/vnd.apache.arrow.stream"] {
            let request = Request::post("/api/v1/sql").header("accept", accept).body(Full::new(Bytes::from(asks.clone()))).unwrap();
            let reply = handle(endpoint.clone(), request).await.unwrap();
            assert_eq!(reply.status(), StatusCode::OK, "{accept}");
            let bytes = reply.into_body().collect().await.unwrap().to_bytes();
            assert!(bytes.windows(12).any(|window| window == b"drop table m"), "{accept}");
        }
        // Its plan has them in it, and reads no row.
        let (status, plan) = sent(&endpoint, Request::post("/api/v1/explain"), &body("select value from range(0, 9) where value = $1", serde_json::json!([4]))).await;
        assert!(status == StatusCode::OK && plan.contains("value@0 = 4"), "{status}: {plan}");
        // No values, said or unsaid, is a question with none.
        for none in [r#"{"query": "select 1 as one"}"#, r#"{"query": "select 1 as one", "values": []}"#] {
            assert_eq!(whole(&endpoint, none).await.1["rows"], serde_json::json!([{"one": 1}]), "{none}");
        }
        for (asks, kind, why) in [
            (r#"{"query": "select $1", "values": "a"}"#.to_string(), "request", "must be a list"),
            (r#"{"query": "select $1", "values": null}"#.to_string(), "request", "must be a list"),
            (body("select $1", serde_json::json!([[1, 2]])), "request", "value 1 is a list"),
            (body("select $1", serde_json::json!([{"text": "a"}])), "request", "value 1 is an object"),
            // What is no value of JSON is told by its place in the list as well.
            (r#"{"query": "select $1", "values": [1e400]}"#.to_string(), "request", "value 1 is not read as one: number out of range"),
            (format!(r#"{{"values": ["a, [\"b\"], \\", {{"values": [1, 2]}}, 5, {}], "query": "select $1"}}"#, "9".repeat(400)), "request", "value 4 is not read as one: number out of range"),
            ("{\"query\": \"select $1\",\n \"values\": [1,\n 2, NaN]}".to_string(), "request", "value 3 is not read as one: expected value at line 3"),
            (r#"{"query": "select $1 + $2", "values": ["a", "\ud800"]}"#.to_string(), "request", "value 2 is not read as one: "),
            ("{\"query\": \"select $1\", \"values\": [true, \"a\nb\", 1]}".to_string(), "request", "value 2 is not read as one: control character"),
            (r#"{"query": "select $1", "values": [1, 2,]}"#.to_string(), "request", "value 3 is not read as one: trailing comma"),
            (r#"{"query": "select $1", "values": [1, 2], "max_rows": 1e400}"#.to_string(), "request", "the body must be"),
            (r#"{"values": 5, "query": [NaN]}"#.to_string(), "request", "the body must be"),
            (r#"{"query": "select $1", "values": [1, 2]"#.to_string(), "request", "the body must be"),
            (r#"{"query": "select $1", "values": [1, 2"#.to_string(), "request", "the body must be"),
            (body("select $1", serde_json::json!([])), "question", "the question names $1, and no value was sent with it"),
            (body("select $1 + $2", serde_json::json!([1])), "question", "the question names $2, and 1 value was sent with it"),
            (body("select $1", serde_json::json!([1, 2])), "question", "does not name value 2"),
            (body("select value from range(0, 9) limit $1", serde_json::json!(["a"])), "question", "$1 is a text"),
            (body("select 1; select $1", serde_json::json!([1])), "question", ""),
        ] {
            for path in ["/api/v1/sql", "/api/v1/explain"] {
                let (status, reply) = sent(&endpoint, Request::post(path), &asks).await;
                let reply: Value = serde_json::from_str(&reply).unwrap();
                assert_eq!((status, reply["kind"].as_str()), (StatusCode::BAD_REQUEST, Some(kind)), "{path}: {asks}: {reply}");
                assert!(reply["error"].as_str().unwrap().contains(why), "{path}: {asks}: {reply}");
            }
            assert_eq!(lines(&endpoint, &asks).await.0, StatusCode::BAD_REQUEST, "{asks}");
        }
        // One value named so often that the question written out is longer than one may be.
        let often = |times: usize| body(&format!("select {}", (0..times).map(|n| format!("$1 as c{n}")).collect::<Vec<_>>().join(", ")), serde_json::json!(["x".repeat(1_000)]));
        assert_eq!(whole(&endpoint, &often(5)).await.0, StatusCode::OK);
        for path in ["/api/v1/sql", "/api/v1/explain"] {
            let (status, reply) = sent(&endpoint, Request::post(path), &often(10)).await;
            assert!(status == StatusCode::PAYLOAD_TOO_LARGE && reply.contains("\"size\"") && reply.contains("with its values written"), "{status}: {reply}");
        }
        // A token's workspaces are read of the words, which no value changes.
        assert_eq!(endpoint.engine.workspaces_asked("select $1 from acme.logs").unwrap(), endpoint.engine.workspaces_asked("select 'other.logs' from acme.logs").unwrap());
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_without_an_answer_is_told_which_kind_of_thing_was_wrong() {
        let endpoint = endpoint(Limits { question_bytes: 200, ..Limits::default() });
        for (body, kind) in [
            ("select 1", "request"),
            (r#"["select 1"]"#, "request"),
            (r#"{"sql": "select 1"}"#, "request"),
            (r#"{"query": 1}"#, "request"),
            (r#"{"query": "select 1", "maxrows": 5}"#, "request"),
            (r#"{"query": "select 1", "max_rows": -1}"#, "request"),
            (r#"{"query": "select 1", "max_rows": "5"}"#, "request"),
            (r#"{"query": "select 1", "values": 5}"#, "request"),
            (r#"{"query": "select 1", "timeout_ms": 0}"#, "request"),
            (r#"{"query": "selec 1"}"#, "question"),
            (r#"{"query": "select * from nowhere(1, 2)"}"#, "question"),
            (r#"{"query": "select nothing from generate_series(1, 2)"}"#, "question"),
            (r#"{"query": "select 1 / 0"}"#, "question"),
            (r#"{"query": "select 1 / (value - 2) from generate_series(1, 3)"}"#, "question"),
            (r#"{"query": "create table made as select 1"}"#, "question"),
            (r#"{"query": "drop table made"}"#, "question"),
            (r#"{"query": "set datafusion.execution.batch_size = 1"}"#, "question"),
            (r#"{"query": "copy (select 1) to '/tmp/siglake-query-copied.csv'"}"#, "question"),
            (r#"{"query": "insert into made values (1)"}"#, "question"),
        ] {
            let (status, reply) = whole(&endpoint, body).await;
            assert_eq!((status, reply["kind"].as_str()), (StatusCode::BAD_REQUEST, Some(kind)), "{body}: {reply}");
            assert!(reply["error"].as_str().is_some_and(|why| !why.is_empty()), "{body}: {reply}");
            // The same with the status when it was asked a line at a time.
            let (status, said) = lines(&endpoint, body).await;
            assert_eq!((status, said.len(), said[0]["kind"].as_str()), (StatusCode::BAD_REQUEST, 1, Some(kind)), "{body}: {said:?}");
        }
        assert!(whole(&endpoint, r#"{"query": "select 1", "maxrows": 5}"#).await.1["error"].as_str().unwrap().contains("maxrows"));
        // A body longer than it may be: whether or not it said how long it is.
        let long = format!(r#"{{"query": "select '{}'"}}"#, "x".repeat(200));
        for request in [Request::post("/api/v1/sql"), Request::post("/api/v1/sql").header("content-length", long.len()), Request::post("/api/v1/explain")] {
            let (status, reply) = sent(&endpoint, request, &long).await;
            assert_eq!(status, StatusCode::PAYLOAD_TOO_LARGE, "{reply}");
            assert_eq!(serde_json::from_str::<Value>(&reply).unwrap()["kind"], "size");
        }
        let fits = format!(r#"{{"query": "select '{}' as x"}}"#, "x".repeat(160));
        assert!(fits.len() <= 200);
        assert_eq!(whole(&endpoint, &fits).await.0, StatusCode::OK);
        // A plan of what cannot be planned, and a path that is none.
        let (status, reply) = sent(&endpoint, Request::post("/api/v1/explain"), r#"{"query": "select nothing from generate_series(1, 2)"}"#).await;
        assert_eq!((status, serde_json::from_str::<Value>(&reply).unwrap()["kind"].as_str()), (StatusCode::BAD_REQUEST, Some("question")), "{reply}");
        let (status, reply) = sent(&endpoint, Request::post("/api/v1/explain"), r#"{"query": "select 1"}"#).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        let (status, reply) = sent(&endpoint, Request::get("/api/v1/sql"), "").await;
        assert_eq!((status, serde_json::from_str::<Value>(&reply).unwrap()["kind"].as_str()), (StatusCode::NOT_FOUND, Some("request")));
    }

    /// What fails a question by no fault of its own is said in the log, as
    /// it is to the asker: the same once in a while, and no flood of others.
    #[test]
    fn the_log_says_what_failed_a_question_and_the_same_once_a_minute() {
        let served = Served::default();
        let said = |served: &Served| served.failures.said.lock().unwrap().iter().map(|(_, why)| why.clone()).collect::<Vec<_>>();
        let failed = |why: &str| Unanswered::Failed(anyhow::anyhow!("{why}"));
        for _ in 0..3 {
            served.count(&failed("data/a.parquet cannot be read"));
            served.count(&failed("data/b.parquet cannot be read"));
        }
        served.count(&Unanswered::Question(anyhow::anyhow!("no such column")));
        served.count(&failed(crate::TASK_ENDED));
        assert_eq!(said(&served), ["data/a.parquet cannot be read", "data/b.parquet cannot be read"]);
        let (failures, now) = (Failures::default(), Instant::now());
        assert!(failures.said("a", now) && !failures.said("a", now + Duration::from_secs(59)));
        assert!(failures.said("a", now + Duration::from_secs(60)));
        assert_eq!((0..200).filter(|n| failures.said(&format!("b{n}"), now + Duration::from_secs(61))).count(), Failures::MOST - 1);
        assert!(failures.said("c", now + Duration::from_secs(121)));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_answer_asked_a_line_at_a_time_is_sent_as_its_rows_are_read() {
        // The server's most rows is for answers it holds whole: not for
        // these. On one thread of rows, so that they come in their order.
        let endpoint = endpoint_of(Limits { rows: Some(1000), ..Limits::default() }, crate::Options { target_partitions: 1, ..crate::Options::default() });
        let rows_of = |said: &[Value]| -> Vec<u64> { said.iter().filter_map(|line| line.get("rows")).flat_map(|rows| rows.as_array().unwrap().iter().map(|row| row["value"].as_u64().unwrap())).collect() };
        let (status, said) = lines(&endpoint, r#"{"query": "select value from generate_series(1, 20000)"}"#).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(said[0], json!({"columns": ["value"]}));
        // More lines of rows than one: they were not held to be sent together.
        assert!(said.len() > 3 && said[1..said.len() - 1].iter().all(|line| line.as_object().unwrap().len() == 1 && line["rows"].as_array().is_some_and(|rows| !rows.is_empty())), "{} lines", said.len());
        assert_eq!(rows_of(&said), (1..=20000).collect::<Vec<u64>>());
        let last = said.last().unwrap();
        assert_eq!((&last["row_count"], &last["truncated"]), (&json!(20000), &json!(false)), "{last}");
        assert!(last["stats"]["elapsed_ms"].as_f64().is_some(), "{last}");
        // The question's own most.
        let (status, said) = lines(&endpoint, r#"{"query": "select value from generate_series(1, 20000)", "max_rows": 9000}"#).await;
        let last = said.last().unwrap();
        assert_eq!((status, rows_of(&said).len(), &last["row_count"], &last["truncated"]), (StatusCode::OK, 9000, &json!(9000), &json!(true)));
        // No row at all: the columns and the count.
        let (status, said) = lines(&endpoint, r#"{"query": "select value from generate_series(1, 5) where value > 9"}"#).await;
        assert_eq!((status, said.len(), &said[0], &said[1]["row_count"], &said[1]["truncated"]), (StatusCode::OK, 2, &json!({"columns": ["value"]}), &json!(0), &json!(false)));
        assert_eq!(metric(&endpoint, "siglake_query_questions_failed"), 0);
        // What goes wrong after rows have been sent is the last line: the
        // status went before it. The answer is not whole, and says so by
        // not counting its rows. The row that cannot be worked out is the
        // last of two million: the rows of a short answer are worked out
        // together, and the failure may then come before any of them.
        let (status, said) = lines(&endpoint, r#"{"query": "select 100 / (2000000 - value) as value from generate_series(1, 2000000)"}"#).await;
        let last = said.last().unwrap();
        assert_eq!((status, last["kind"].as_str(), last.get("row_count")), (StatusCode::OK, Some("question"), None), "{last}");
        assert!(!rows_of(&said).is_empty() && rows_of(&said).len() < 2_000_000);
        // As running as long as it may.
        let (status, said) = lines(&endpoint, r#"{"query": "select value from generate_series(1, 50000000)", "timeout_ms": 40}"#).await;
        let last = said.last().unwrap();
        assert_eq!((status, last["kind"].as_str(), last.get("row_count")), (StatusCode::OK, Some("time"), None), "{last}");
        assert!(said.len() > 2);
        settled(&endpoint).await;
        assert_eq!((metric(&endpoint, "siglake_query_questions"), metric(&endpoint, "siglake_query_questions_failed"), metric(&endpoint, "siglake_query_questions_out_of_time"), metric(&endpoint, "siglake_query_questions_under_way")), (5, 2, 1, 0));
    }

    const ARROW: &str = "application/vnd.apache.arrow.stream";
    const CSV: &str = "text/csv";
    const PARQUET: &str = "application/vnd.apache.parquet";

    /// What was said after a reply, by an asker that takes trailers.
    type After = Option<hyper::HeaderMap>;

    /// A reply in the form asked for with `accept`: its status, what it says
    /// it is and what it says will be said after it, and its bytes with what
    /// was said after them, or `Err` for a reply that ended short.
    async fn formed(endpoint: &Arc<Endpoint>, accept: &str, trailers: bool, body: &str) -> (StatusCode, String, Option<String>, Result<(Bytes, After), Cut>) {
        let request = Request::post("/api/v1/sql").header("accept", accept);
        let request = if trailers { request.header("te", "trailers") } else { request };
        let response = handle(endpoint.clone(), request.body(Full::new(Bytes::from(body.to_string()))).unwrap()).await.unwrap();
        let said = |name: &str| response.headers().get(name).map(|value| value.to_str().unwrap().to_string());
        let (status, is, after) = (response.status(), said("content-type").unwrap(), said("trailer"));
        let reply = response.into_body().collect().await.map(|reply| (reply.trailers().cloned(), reply.to_bytes())).map(|(after, bytes)| (bytes, after));
        (status, is, after, reply)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_answer_is_the_same_rows_in_every_form() {
        use crate::forms::tests::{arrow_read, as_json, csv_read, parquet_read};
        use crate::forms::{STATS, TRUNCATED};
        let endpoint = endpoint(Limits { rows: None, ..Limits::default() });
        // Every kind of value a question gives: numbers, text with what CSV
        // puts between quotes, no value and empty text, text DataFusion
        // makes as a view, a time, a list and a struct.
        let rows = "select value as n, value / 4.0 as quarter, value % 2 = 0 as even, \
            case when value % 5 = 0 then null when value % 5 = 1 then '' else concat('a \"', cast(value as varchar), '\", b') end as said, \
            cast(value as varchar) as shown, to_timestamp_micros(1766000000000000 + value * 1000001) as at, \
            make_array(value, null, value + 1) as list, named_struct('key', concat('k', cast(value as varchar)), 'value', value) as pair \
            from generate_series(1, 20000)";
        let ask = |sql: String, more: Value| {
            let mut body = json!({"query": sql});
            body.as_object_mut().unwrap().extend(more.as_object().unwrap().clone());
            body.to_string()
        };
        let all = ask(format!("{rows} order by n"), json!({}));
        let (status, whole_answer) = whole(&endpoint, &all).await;
        assert_eq!((status, &whole_answer["row_count"]), (StatusCode::OK, &json!(20000)), "{whole_answer}");
        let expected = whole_answer["rows"].as_array().unwrap();
        let names = ["n", "quarter", "even", "said", "shown", "at", "list", "pair"];
        assert_eq!(whole_answer["columns"], json!(names));

        // An Arrow stream: the rows as they are, and after them what the JSON answers say of themselves.
        let (status, is, after, reply) = formed(&endpoint, ARROW, true, &all).await;
        assert_eq!((status, is.as_str(), after.as_deref()), (StatusCode::OK, ARROW, Some(SAID_AFTER)));
        let (bytes, said) = reply.unwrap();
        let said = said.expect("what is said after");
        assert_eq!((said["siglake-row-count"].to_str().unwrap(), said["siglake-truncated"].to_str().unwrap()), ("20000", "false"));
        assert!(serde_json::from_str::<Value>(said["siglake-stats"].to_str().unwrap()).unwrap()["elapsed_ms"].as_f64().is_some());
        let (schema, read) = arrow_read(&bytes);
        assert_eq!(schema.fields().iter().map(|field| field.name().as_str()).collect::<Vec<_>>(), names);
        assert_eq!(schema.field_with_name("shown").unwrap().data_type(), &arrow::datatypes::DataType::Utf8);
        assert!(read.len() > 1, "sent as it was read, a batch at a time");
        assert_eq!(&as_json(&read), expected);

        // A Parquet file: the same, and whether it was cut in its own metadata.
        let (status, is, _, reply) = formed(&endpoint, PARQUET, true, &all).await;
        assert_eq!((status, is.as_str()), (StatusCode::OK, PARQUET));
        let (bytes, said) = reply.unwrap();
        assert_eq!(said.unwrap()["siglake-row-count"], "20000");
        let (_, read, said, _) = parquet_read(bytes.to_vec());
        assert_eq!(&as_json(&read), expected);
        assert!(said.contains(&(TRUNCATED.to_string(), Some("false".to_string()))) && said.iter().any(|(key, _)| key == STATS), "{said:?}");

        // CSV: the names, then each value as the text a question's own cast
        // to text gives, a list and a struct as the JSON answers have them,
        // and no value told from empty text.
        let (status, is, _, reply) = formed(&endpoint, CSV, true, &all).await;
        assert_eq!((status, is.as_str()), (StatusCode::OK, "text/csv; charset=utf-8; header=present"));
        let (bytes, said) = reply.unwrap();
        assert_eq!(said.unwrap()["siglake-truncated"], "false");
        let read = csv_read(std::str::from_utf8(&bytes).unwrap());
        assert_eq!(read[0], names.iter().map(|name| Some(name.to_string())).collect::<Vec<_>>());
        let as_text = ask(format!("select cast(n as varchar) as n, cast(quarter as varchar) as quarter, cast(even as varchar) as even, said, shown, cast(at as varchar) as at from ({rows}) order by cast(n as bigint)"), json!({}));
        let (status, as_text) = whole(&endpoint, &as_text).await;
        assert_eq!(status, StatusCode::OK, "{as_text}");
        assert_eq!(read.len(), 1 + 20000);
        for (at, cells) in read[1..].iter().enumerate() {
            for (cell, name) in names[..6].iter().enumerate() {
                assert_eq!(cells[cell].as_deref(), as_text["rows"][at].get(name).map(|text| text.as_str().unwrap()), "{name} of row {at}");
            }
            for (cell, name) in [(6, "list"), (7, "pair")] {
                assert_eq!(serde_json::from_str::<Value>(cells[cell].as_deref().unwrap()).unwrap(), expected[at][name], "{name} of row {at}");
            }
        }
        // Row 5 has no value in `said`, row 1 has empty text, and row 2 has quotes and a comma.
        assert_eq!((&read[5][3], read[1][3].as_deref(), read[2][3].as_deref()), (&None, Some(""), Some(r#"a "2", b"#)));
        let text = std::str::from_utf8(&bytes).unwrap();
        assert!(text.contains("\n1,0.25,false,\"\",1,") && text.contains("\n5,1.25,false,,5,") && text.contains("\n2,0.5,true,\"a \"\"2\"\", b\",2,"), "{}", &text[..400]);

        // The question's own most rows cuts each of them, and each says so
        // where it can: after the reply for all three, and a Parquet file
        // in itself. An asker that takes no trailers is told nothing after.
        let cut = ask(format!("{rows} order by n"), json!({"max_rows": 9000}));
        for accept in [ARROW, CSV, PARQUET] {
            let (status, _, after, reply) = formed(&endpoint, accept, true, &cut).await;
            let (bytes, said) = reply.unwrap();
            let said = said.unwrap();
            assert_eq!((status, after.as_deref(), said["siglake-row-count"].to_str().unwrap(), said["siglake-truncated"].to_str().unwrap()), (StatusCode::OK, Some(SAID_AFTER), "9000", "true"), "{accept}");
            let (status, _, after, reply) = formed(&endpoint, accept, false, &cut).await;
            let (again, said) = reply.unwrap();
            assert_eq!((status, after, said.is_none()), (StatusCode::OK, None, true), "{accept}");
            let rows = match accept {
                ARROW => as_json(&arrow_read(&bytes).1),
                PARQUET => {
                    let (_, read, said, _) = parquet_read(bytes.to_vec());
                    assert!(said.contains(&(TRUNCATED.to_string(), Some("true".to_string()))), "{said:?}");
                    as_json(&read)
                }
                _ => {
                    assert_eq!(bytes, again);
                    let read = csv_read(std::str::from_utf8(&bytes).unwrap());
                    assert_eq!((read.len(), read[9000][0].as_deref()), (1 + 9000, Some("9000")));
                    continue;
                }
            };
            assert_eq!(&rows[..], &expected[..9000], "{accept}");
        }

        // No row at all: the columns, in each form's own way.
        let none = ask(format!("select * from ({rows}) where n > 99999"), json!({}));
        let (_, _, _, reply) = formed(&endpoint, ARROW, false, &none).await;
        let (schema, read) = arrow_read(&reply.unwrap().0);
        assert_eq!((schema.fields().len(), read.len()), (8, 0));
        let (_, _, _, reply) = formed(&endpoint, CSV, false, &none).await;
        assert_eq!(&reply.unwrap().0[..], b"n,quarter,even,said,shown,at,list,pair\n");
        let (_, _, _, reply) = formed(&endpoint, PARQUET, false, &none).await;
        let (schema, read, _, _) = parquet_read(reply.unwrap().0.to_vec());
        assert_eq!((schema.fields().len(), read.iter().map(|batch| batch.num_rows()).sum::<usize>()), (8, 0));
        // A plan is text whatever is accepted, and lines of JSON say nothing after themselves.
        let response = handle(endpoint.clone(), Request::post("/api/v1/explain").header("accept", CSV).body(Full::new(Bytes::from(r#"{"query": "select 1"}"#))).unwrap()).await.unwrap();
        assert_eq!((response.status(), response.headers()["content-type"].to_str().unwrap()), (StatusCode::OK, "text/plain"));
        let (status, is, after, reply) = formed(&endpoint, "application/x-ndjson", true, r#"{"query": "select 1 as one"}"#).await;
        assert_eq!((status, is.as_str(), after, reply.unwrap().1.is_none()), (StatusCode::OK, "application/x-ndjson", None, true));
        settled(&endpoint).await;
        assert_eq!(metric(&endpoint, "siglake_query_questions_failed"), 0);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn what_goes_wrong_after_the_first_rows_ends_a_reply_that_is_not_json_short() {
        let endpoint = endpoint(Limits::default());
        for accept in [ARROW, CSV, PARQUET] {
            // Before any row is sent it is told with a status and in JSON, whatever was asked for.
            let (status, is, _, reply) = formed(&endpoint, accept, true, r#"{"query": "select nothing from generate_series(1, 2)"}"#).await;
            let reply: Value = serde_json::from_slice(&reply.unwrap().0).unwrap();
            assert_eq!((status, is.as_str(), reply["kind"].as_str()), (StatusCode::BAD_REQUEST, "application/json", Some("question")), "{accept}: {reply}");
            // After that the status has gone, and these forms have no place
            // to say it: the reply ends short, which is no end of a body.
            let (status, is, _, reply) = formed(&endpoint, accept, true, r#"{"query": "select 100 / (2000000 - value) as value from generate_series(1, 2000000)"}"#).await;
            assert_eq!((status, is.starts_with(accept), reply.is_err()), (StatusCode::OK, true, true), "{accept}");
            // As running as long as it may.
            let (status, _, _, reply) = formed(&endpoint, accept, false, r#"{"query": "select value from generate_series(1, 50000000)", "timeout_ms": 40}"#).await;
            assert_eq!((status, reply.is_err()), (StatusCode::OK, true), "{accept}");
        }
        settled(&endpoint).await;
        assert_eq!((metric(&endpoint, "siglake_query_questions"), metric(&endpoint, "siglake_query_questions_failed"), metric(&endpoint, "siglake_query_questions_out_of_time"), metric(&endpoint, "siglake_query_questions_under_way")), (9, 9, 3, 0));
        // And the reader answers the next.
        let (status, _, _, reply) = formed(&endpoint, CSV, false, r#"{"query": "select 1 as one"}"#).await;
        assert_eq!((status, &reply.unwrap().0[..]), (StatusCode::OK, &b"one\n1\n"[..]));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_question_more_than_may_be_answered_at_once_is_told_to_come_back() {
        let endpoint = endpoint(Limits { at_once: Some(1), ..Limits::default() });
        // More rows than any machine sums in the time it may take: a billion were summed inside it by sixteen x86 processors.
        let long = r#"{"query": "select sum(value % 7) as n from generate_series(1, 1000000000000)", "timeout_ms": 1500}"#;
        let first = tokio::spawn({
            let endpoint = endpoint.clone();
            async move { whole(&endpoint, long).await.0 }
        });
        while metric(&endpoint, "siglake_query_questions_under_way") == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        for accept in [None, Some("application/x-ndjson")] {
            let request = accept.into_iter().fold(Request::post("/api/v1/sql"), |request, accept| request.header("accept", accept));
            let response = handle(endpoint.clone(), request.body(Full::new(Bytes::from(r#"{"query": "select 1"}"#))).unwrap()).await.unwrap();
            assert_eq!((response.status(), response.headers().get("retry-after").map(|after| after.as_bytes())), (StatusCode::SERVICE_UNAVAILABLE, Some(&b"1"[..])));
            let reply: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
            assert_eq!(reply["kind"], "busy");
        }
        // A plan is no question under way.
        assert_eq!(sent(&endpoint, Request::post("/api/v1/explain"), r#"{"query": "select 1"}"#).await.0, StatusCode::OK);
        assert_eq!(metric(&endpoint, "siglake_query_questions_refused"), 2);
        assert_eq!(first.await.unwrap(), StatusCode::GATEWAY_TIMEOUT);
        assert_eq!(whole(&endpoint, r#"{"query": "select 1"}"#).await.0, StatusCode::OK);
        // Those told to come back were not begun: two ended, one of them unanswered.
        settled(&endpoint).await;
        assert_eq!((metric(&endpoint, "siglake_query_questions"), metric(&endpoint, "siglake_query_questions_failed"), metric(&endpoint, "siglake_query_questions_refused")), (2, 1, 2));
    }

    /// The file of limits a test's reader is given, and where it is.
    fn held_to(what: &str, text: &str) -> (std::path::PathBuf, Arc<siglake::limits::Limits>) {
        let path = std::env::temp_dir().join(format!("siglake-query-limits-{what}-{}.json", std::process::id()));
        std::fs::write(&path, text).unwrap();
        let limits = Arc::new(siglake::limits::Limits::open(&path).unwrap());
        (path, limits)
    }

    #[test]
    fn a_question_has_a_place_in_each_workspace_it_reads_or_in_none() {
        let (path, held_to) = held_to("places", r#"{"default": {"questions_at_once": 2}, "workspaces": {"acme": {"questions_at_once": 1}, "free": {}}}"#);
        let served = Arc::new(Served::default());
        let of = |names: &[&str]| names.iter().map(|name| name.to_string()).collect::<Vec<_>>();
        let counted = |name: &str| served.placed.lock().unwrap().get(name).copied();
        let refused = || served.workspaces_refused.load(Relaxed);
        let first = served.place(&of(&["acme", "other"]), &held_to).unwrap().unwrap();
        assert_eq!((counted("acme"), counted("other"), refused()), (Some(1), Some(1), 0));
        // acme has as many as it may: one that reads it and another's has a place in neither.
        assert!(matches!(served.place(&of(&["acme", "other"]), &held_to), Err(NoPlace { workspace, most: 1 }) if workspace == "acme"));
        assert_eq!((counted("acme"), counted("other"), refused()), (Some(1), Some(1), 1));
        // A workspace the file does not name is held to the default, each on its own.
        let second = served.place(&of(&["other"]), &held_to).unwrap().unwrap();
        assert!(matches!(served.place(&of(&["other"]), &held_to), Err(NoPlace { workspace, most: 2 }) if workspace == "other"));
        let third = served.place(&of(&["third"]), &held_to).unwrap().unwrap();
        // One named and held to nothing takes no place, nor does a question that reads no table.
        assert!(served.place(&of(&["free"]), &held_to).unwrap().is_none() && served.place(&[], &held_to).unwrap().is_none());
        assert_eq!(counted("free"), None);
        // Let go, a place is the next one's.
        drop(first);
        assert_eq!((counted("acme"), counted("other"), counted("third"), refused()), (None, Some(1), Some(1), 2));
        let next = served.place(&of(&["acme", "other"]), &held_to).unwrap().unwrap();
        assert_eq!((counted("acme"), counted("other")), (Some(1), Some(2)));
        drop((second, third, next));
        // A workspace with none under way is kept no longer; what was refused is.
        assert_eq!((counted("acme"), counted("other"), counted("third"), refused()), (None, None, None, 2));
        assert!(served.placed.lock().unwrap().is_empty());
        std::fs::remove_file(&path).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_workspace_is_held_to_its_questions_at_once_and_the_others_are_answered() {
        use crate::kept::tests::{made, scratch};
        let dir = scratch("places");
        let catalog = siglake::catalog::Catalog::memory();
        made(Some(&catalog), &dir, "acme.logs", siglake::batch::Shape::Otel).await;
        made(Some(&catalog), &dir, "ours.logs", siglake::batch::Shape::Otel).await;
        let engine = Arc::new(Engine::with_catalog(&[], &crate::Options::default(), Some(catalog)).unwrap());
        let (path, limits) = held_to("asked", r#"{"workspaces": {"acme": {"questions_at_once": 1, "mib_per_second": 4}}}"#);
        let endpoint = Endpoint::held_to(engine, None, true, Limits::default(), Some(limits));
        let said = |endpoint: &Arc<Endpoint>| {
            let mut text = String::new();
            questions(&endpoint.served, &mut text);
            workspaces(&endpoint.served, &mut text);
            text
        };
        // One of acme's that runs as long as it may: more rows than are summed in the time, and a table of acme's named.
        let long = r#"{"query": "select sum(value % 7) as n from generate_series(1, 1000000000000) where value > (select count(*) from acme.logs)", "timeout_ms": 1500}"#;
        let first = tokio::spawn({
            let endpoint = endpoint.clone();
            async move { whole(&endpoint, long).await.0 }
        });
        while metric(&endpoint, "siglake_query_questions_under_way") == 0 {
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        // Another of acme's is told to come back and whose limit it is, however it is asked.
        for accept in [None, Some("application/x-ndjson")] {
            let request = accept.into_iter().fold(Request::post("/api/v1/sql"), |request, accept| request.header("accept", accept));
            let response = handle(endpoint.clone(), request.body(Full::new(Bytes::from(r#"{"query": "select count(*) as n from acme.logs"}"#))).unwrap()).await.unwrap();
            assert_eq!((response.status(), response.headers().get("retry-after").map(|after| after.as_bytes())), (StatusCode::TOO_MANY_REQUESTS, Some(&b"1"[..])));
            let reply: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
            assert!(reply["kind"] == "busy" && reply["error"].as_str().unwrap().starts_with("1 questions of the workspace \"acme\" are being answered"), "{reply}");
        }
        // So is one that reads acme's table and another's. One of another workspace is answered, and one
        // that reads no table, and a plan of acme's, which is no question under way.
        assert_eq!(whole(&endpoint, r#"{"query": "select (select count(*) from ours.logs) + (select count(*) from acme.logs) as n"}"#).await.0, StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(whole(&endpoint, r#"{"query": "select count(*) as n from ours.logs"}"#).await.0, StatusCode::OK);
        assert_eq!(whole(&endpoint, r#"{"query": "select 1"}"#).await.0, StatusCode::OK);
        // What is asked of a table's attributes is a question of its workspace.
        for (path, key) in [("/api/v1/attributes", ""), ("/api/v1/attributes/values", r#", "key": "k""#)] {
            for (table, wanted) in [("acme.logs", StatusCode::TOO_MANY_REQUESTS), ("ours.logs", StatusCode::OK)] {
                let (status, reply) = sent(&endpoint, Request::post(path), &format!(r#"{{"table": "{table}"{key}}}"#)).await;
                assert_eq!(status, wanted, "{path} of {table}: {reply}");
            }
        }
        assert_eq!(sent(&endpoint, Request::post("/api/v1/explain"), r#"{"query": "select count(*) as n from acme.logs"}"#).await.0, StatusCode::OK);
        let text = said(&endpoint);
        assert!(text.contains("siglake_query_workspace_questions_under_way{workspace=\"acme\"} 1\n") && text.contains("siglake_query_workspace_questions_refused 5\n"), "{text}");
        assert!(!text.contains("workspace=\"ours\"") && metric(&endpoint, "siglake_query_questions_refused") == 5, "{text}");
        // When acme's own has ended its next is answered.
        assert_eq!(first.await.unwrap(), StatusCode::GATEWAY_TIMEOUT);
        settled(&endpoint).await;
        assert_eq!(whole(&endpoint, r#"{"query": "select count(*) as n from acme.logs"}"#).await.0, StatusCode::OK);
        settled(&endpoint).await;
        let text = said(&endpoint);
        assert!(!text.contains("workspace=\"acme\"") && text.contains("siglake_query_workspace_questions_refused 5\n"), "{text}");
        std::fs::remove_file(&path).unwrap();
    }

    /// Long questions that wait for a place among the long ones, and will
    /// be told to come back, hold no place among the questions the reader
    /// answers at once: a short one is answered meanwhile. Each is then
    /// counted as refused and not as a question that failed, and is told
    /// another time to come back at.
    #[tokio::test(flavor = "multi_thread")]
    async fn long_questions_that_wait_for_a_place_are_in_no_short_questions_way() {
        use crate::short::tests::{made, put_as, records};
        use siglake::parquet_out::ParquetOptions;
        let dir = std::env::temp_dir().join(format!("siglake-server-aside-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (at, store, mut table) = made(&dir, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, 6_000, "prompt"), siglake::batch::Shape::Otel, true, &ParquetOptions { row_group_rows: 500, ..ParquetOptions::default() }).await;
        let lanes = crate::lanes::Settings { long_bytes: 1 << 20, at_once: 1, wait: Duration::from_secs(2), ..Default::default() };
        let engine = Arc::new(Engine::with_catalog(&[("logs".to_string(), at)], &crate::Options { lanes, ..crate::Options::default() }, None).unwrap());
        let endpoint = Endpoint::held_to(engine.clone(), None, true, Limits { at_once: Some(2), ..Limits::default() }, None);
        assert_eq!(whole(&endpoint, r#"{"query": "select 1"}"#).await.0, StatusCode::OK);
        // The one place among the long questions is taken.
        let held = engine.lanes.question();
        engine.lanes().seat(&held, crate::lanes::Why::Bytes).await.unwrap();
        // Two long questions, a word looked for in every row's long text:
        // as many as the reader answers at once.
        let asked: Vec<_> = (0..2)
            .map(|_| {
                let endpoint = endpoint.clone();
                tokio::spawn(async move {
                    let long = r#"{"query": "select count(*) as n from logs where log_attributes['prompt'] like '%abc%'"}"#;
                    handle(endpoint, Request::post("/api/v1/sql").body(Full::new(Bytes::from(long))).unwrap()).await.unwrap()
                })
            })
            .collect();
        let began = Instant::now();
        while engine.lanes().counted.waited.load(Relaxed) < 2 {
            assert!(began.elapsed() < Duration::from_secs(10), "the long questions never came to wait");
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        // While they wait they are among no questions under way, and a
        // short one is answered, and one that reads no table.
        assert_eq!(metric(&endpoint, "siglake_query_questions_under_way"), 0);
        assert_eq!(whole(&endpoint, r#"{"query": "select body from logs limit 1"}"#).await.0, StatusCode::OK);
        assert_eq!(whole(&endpoint, r#"{"query": "select 1"}"#).await.0, StatusCode::OK);
        assert!(asked.iter().all(|asked| !asked.is_finished()), "the long questions were to be waiting still, {:?} on", began.elapsed());
        // Then each is told to come back, at a time of its own.
        let mut after = Vec::new();
        for asked in asked {
            let response = asked.await.unwrap();
            assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
            after.push(response.headers().get("retry-after").and_then(|after| after.to_str().ok()?.parse::<u64>().ok()).unwrap());
            let reply: Value = serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
            assert_eq!(reply["kind"], "long", "{reply}");
        }
        after.sort();
        assert_eq!(after, [crate::lanes::AGAIN_AFTER[0], crate::lanes::AGAIN_AFTER[1]]);
        // Told to come back is refused: no question that ended, none that
        // failed, and no time among the times questions took.
        settled(&endpoint).await;
        assert_eq!((metric(&endpoint, "siglake_query_questions"), metric(&endpoint, "siglake_query_questions_failed"), metric(&endpoint, "siglake_query_questions_refused")), (3, 0, 2));
        drop(held);
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A long question read on threads of its own that fails holds nothing
    /// when its asker is told: the steps of its plan are let go of on the
    /// long questions' threads, and its reply waits until they are.
    #[tokio::test(flavor = "multi_thread")]
    async fn what_a_failed_long_question_on_threads_of_its_own_held_is_given_back_before_its_asker_is_told() {
        use crate::short::tests::{made, put_as, records};
        use siglake::parquet_out::ParquetOptions;
        let dir = std::env::temp_dir().join(format!("siglake-server-long-threads-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let (at, store, mut table) = made(&dir, "logs").await;
        put_as(&store, &mut table, "f0", &records(0, 6_000, "prompt"), siglake::batch::Shape::Otel, true, &ParquetOptions { row_group_rows: 500, ..ParquetOptions::default() }).await;
        let lanes = crate::lanes::Settings { long_bytes: 1 << 20, threads: 2, ..Default::default() };
        let engine = Arc::new(Engine::with_catalog(&[("logs".to_string(), at)], &crate::Options { questions_memory_bytes: 8 << 20, lanes, ..crate::Options::default() }, None).unwrap());
        let endpoint = Endpoint::new(engine.clone(), None, true, Limits { rows: None, ..Limits::default() });
        // Which threads a question is read on: a function says the name
        // of the thread it is called on, each time it is called for rows.
        let read_on: Arc<std::sync::Mutex<std::collections::BTreeSet<String>>> = Arc::default();
        let says = {
            let read_on = read_on.clone();
            move |values: &[datafusion::logical_expr::ColumnarValue]| -> datafusion::error::Result<datafusion::logical_expr::ColumnarValue> {
                read_on.lock().unwrap().insert(std::thread::current().name().unwrap_or("a thread without a name").to_string());
                Ok(values[0].clone())
            }
        };
        let int = arrow::datatypes::DataType::Int64;
        engine.ctx.register_udf(datafusion::logical_expr::create_udf("read_on", vec![int.clone()], int, datafusion::logical_expr::Volatility::Volatile, Arc::new(says)));
        // Long by what its scan may read, and a half of it that needs more
        // than a question may hold.
        let long = r#"{"query": "select count(*) as n from logs where log_attributes['prompt'] like '%abc%' union all select count(distinct read_on(value) % 50000000) as n from generate_series(1, 50000000)"}"#;
        const ROUNDS: u64 = 5;
        for round in 0..ROUNDS {
            let asked = Instant::now();
            let (status, reply) = whole(&endpoint, long).await;
            assert_eq!((status, reply["kind"].as_str(), engine.questions_memory()), (StatusCode::INSUFFICIENT_STORAGE, Some("memory"), 0), "round {round}: {reply}");
            assert!(asked.elapsed() < crate::held::BACK_WITHIN / 2, "round {round}: told after {:?}", asked.elapsed());
            // So the next question, asked the moment the reply arrived, is
            // not refused for what that one held.
            let (status, reply) = whole(&endpoint, r#"{"query": "select count(distinct value % 1000) as n from generate_series(1, 1000)"}"#).await;
            assert_eq!((status, &reply["rows"]), (StatusCode::OK, &json!([{"n": 1000}])), "round {round}: {reply}");
            given_back(&endpoint).await;
        }
        // Each was a long question, and each was read on the long
        // questions' threads and on no other: a question may be long, and
        // counted so, and read on the reader's threads all the same, as
        // one that is long only by what it has read is.
        assert_eq!(engine.lanes().counted.long_by.iter().map(|long| long.load(Relaxed)).sum::<u64>(), ROUNDS);
        assert_eq!(read_on.lock().unwrap().iter().map(String::as_str).collect::<Vec<_>>(), ["siglake-long"]);
        // And no wait was given up.
        settled(&endpoint).await;
        let waited = engine.memory_waited();
        assert_eq!((engine.questions_memory_returning(), waited.not_back), (0, 0), "{waited:?}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// A question that stands aside is out of the reader's count and of
    /// its workspaces', and in again when it stands aside no more. Let go
    /// of while it stands aside it is counted out once, and what is said
    /// of it after that counts for nothing.
    #[test]
    fn a_question_that_stands_aside_is_counted_out_once_and_in_again_once() {
        let (path, held_to) = held_to("standing", r#"{"workspaces": {"acme": {"questions_at_once": 1}}}"#);
        let served = Arc::new(Served::default());
        let acme = vec!["acme".to_string()];
        let counted = |served: &Arc<Served>| (served.under_way.load(Relaxed), served.placed.lock().unwrap().get("acme").copied());
        let mut question = served.begin(None).unwrap();
        question.places = served.place(&acme, &held_to).unwrap();
        let stands = question.stands_aside();
        assert_eq!(counted(&served), (1, Some(1)));
        // Aside, its place is another's to take; said twice, it is out once.
        stands(true);
        stands(true);
        assert_eq!(counted(&served), (0, None));
        let other = served.place(&acme, &held_to).unwrap().unwrap();
        // In again, it is under way beside the one that took its place.
        stands(false);
        stands(false);
        assert_eq!(counted(&served), (1, Some(2)));
        // Let go of while aside: out once, and nothing said afterwards counts.
        stands(true);
        drop(question);
        assert_eq!(counted(&served), (0, Some(1)));
        stands(false);
        stands(true);
        assert_eq!(counted(&served), (0, Some(1)));
        drop(other);
        assert_eq!(counted(&served), (0, None));
        std::fs::remove_file(&path).unwrap();
    }

    /// The lines that name workspaces are said with those that name
    /// tables and to no one else; a name is said as a label's value is;
    /// and none is kept once its questions have ended.
    #[tokio::test]
    async fn a_workspaces_questions_are_named_with_the_tables_and_no_name_is_kept_or_said_as_it_came() {
        let (path, held_to) = held_to("named", r#"{"default": {"questions_at_once": 1}}"#);
        let engine = Engine::with_catalog(&[], &crate::Options::default(), None).unwrap();
        let served = Arc::new(Served::default());
        let name = "x\"} 1\nfake_metric 1\n#".to_string();
        let place = served.place(std::slice::from_ref(&name), &held_to).unwrap().unwrap();
        assert!(served.place(std::slice::from_ref(&name), &held_to).is_err());
        // Without the tables' lines no workspace is named; how many were
        // told to come back is one number.
        let open = prometheus(&engine, &served, false, false);
        assert!(!open.contains("workspace=") && !open.contains("fake_metric") && open.contains("\nsiglake_query_workspace_questions_refused 1\n"), "{open}");
        // With them the name is on one line, as a label's value is written.
        let all = prometheus(&engine, &served, true, false);
        assert!(all.contains("\nsiglake_query_workspace_questions_under_way{workspace=\"x\\\"} 1\\nfake_metric 1\\n#\"} 1\n"), "{all}");
        assert!(!all.lines().any(|line| line.starts_with("fake_metric")), "{all}");
        // Let go, the name is kept nowhere.
        drop(place);
        assert!(served.placed.lock().unwrap().is_empty());
        assert!(!prometheus(&engine, &served, true, false).contains("workspace="));
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn a_reader_starts_without_the_limits_its_environment_names_when_the_file_is_not_there_for_it() {
        let named = std::env::temp_dir().join(format!("siglake-query-limits-named-{}.json", std::process::id()));
        let _ = std::fs::remove_file(&named);
        // Named by the environment, which may be a server's: none are
        // taken, and the reader goes on.
        assert!(limits_taken(None, Some(named.clone())).unwrap().is_none());
        assert!(limits_taken(None, None).unwrap().is_none());
        // Given to the reader itself, the file has to be there.
        assert!(limits_taken(Some(&named), None).is_err());
        // There and not limits: an error however it was named, as it is a server's.
        std::fs::write(&named, "{").unwrap();
        assert!(limits_taken(None, Some(named.clone())).is_err() && limits_taken(Some(&named), None).is_err());
        std::fs::write(&named, r#"{"default": {"questions_at_once": 3}}"#).unwrap();
        assert_eq!(limits_taken(None, Some(named.clone())).unwrap().unwrap().of("any").questions_at_once, Some(3));
        std::fs::remove_file(&named).unwrap();
    }

    /// A question is under way until it is let go, then ended, and failed
    /// unless it was said to have been answered; each is counted in every
    /// bucket of seconds it fits.
    #[test]
    fn questions_are_counted_as_they_end() {
        let served = Arc::new(Served::default());
        let (mut answered, unanswered) = (served.begin(None).unwrap(), served.begin(Some(2)).unwrap());
        // No third while two are under way and two are the most; it is not counted as ended.
        assert!(served.begin(Some(2)).is_none());
        let mut text = String::new();
        questions(&served, &mut text);
        assert!(text.starts_with("siglake_query_questions_under_way 2\nsiglake_query_questions 0\nsiglake_query_questions_failed 0\n"), "{text}");
        answered.answered();
        drop(answered);
        drop(unanswered);
        let mut text = String::new();
        questions(&served, &mut text);
        assert!(text.starts_with("siglake_query_questions_under_way 0\nsiglake_query_questions 2\nsiglake_query_questions_failed 1\n"), "{text}");
        for line in ["# TYPE siglake_query_question_seconds histogram", "siglake_query_question_seconds_bucket{le=\"0.005\"} 2", "siglake_query_question_seconds_bucket{le=\"2.5\"} 2", "siglake_query_question_seconds_bucket{le=\"30\"} 2", "siglake_query_question_seconds_bucket{le=\"+Inf\"} 2", "siglake_query_question_seconds_count 2"] {
            assert!(text.lines().any(|l| l == line), "{line} in {text}");
        }
        assert!(text.contains("siglake_query_questions_out_of_time 0\nsiglake_query_questions_out_of_memory 0\nsiglake_query_questions_refused 1\n"), "{text}");
        // As many lines as a reader without peers said before there were any.
        assert_eq!(text.lines().count(), 8 + WITHIN_SECS.len() + 3, "{text}");
        // None of them was a part of another reader's question, as a reader that answers parts says.
        let mut parts = String::new();
        answered_for_peers(&served, &mut parts);
        assert!(parts.starts_with("siglake_query_parts_under_way 0\nsiglake_query_parts_for_peers 0\nsiglake_query_parts_refused 0\nsiglake_query_parts_refused_without_secret 0\n"), "{parts}");
        assert_eq!(parts.lines().count(), 4 + 1 + NotLetIn::ALL.len(), "{parts}");
        // A part of another reader's question that had no answer: failed, unless that reader let go of it.
        // A part either way, and one of the reader's questions.
        for (let_go, counted, parts) in [(false, "siglake_query_questions 3\nsiglake_query_questions_failed 2\n", 1), (true, "siglake_query_questions 4\nsiglake_query_questions_failed 2\n", 2)] {
            let mut part = served.begin(None).unwrap();
            part.let_go = Some(Arc::new(AtomicBool::new(let_go)));
            drop(part);
            let mut text = String::new();
            questions(&served, &mut text);
            answered_for_peers(&served, &mut text);
            assert!(text.starts_with(&format!("siglake_query_questions_under_way 0\n{counted}")), "let go of {let_go}: {text}");
            assert!(text.contains(&format!("siglake_query_parts_for_peers {parts}\nsiglake_query_parts_refused 0\n")), "let go of {let_go}: {text}");
        }
        // And one that was refused is a question refused, and a part refused.
        let mut part = served.begin(None).unwrap();
        part.let_go = Some(Arc::new(AtomicBool::new(false)));
        part.refused();
        drop(part);
        let mut text = String::new();
        questions(&served, &mut text);
        answered_for_peers(&served, &mut text);
        assert!(text.contains("siglake_query_questions_refused 2\n") && text.contains("siglake_query_parts_for_peers 2\nsiglake_query_parts_refused 1\n"), "{text}");
    }

    /// An endpoint served, with `threads` threads for its questions: where
    /// it listens, and the threads.
    fn served_on(threads: usize, limits: Limits) -> (SocketAddr, tokio::runtime::Runtime) {
        served(endpoint(limits), threads)
    }

    /// `endpoint` served, its questions answered on `threads` threads.
    pub(super) fn served(endpoint: Arc<Endpoint>, threads: usize) -> (SocketAddr, tokio::runtime::Runtime) {
        served_at(endpoint, threads, "127.0.0.1:0")
    }

    /// `endpoint` served where `listen` says: where this machine reaches
    /// it, which for one that listens on every address is loopback's.
    pub(super) fn served_at(endpoint: Arc<Endpoint>, threads: usize, listen: &str) -> (SocketAddr, tokio::runtime::Runtime) {
        let questions = tokio::runtime::Builder::new_multi_thread().worker_threads(threads).enable_all().build().unwrap();
        let (bound, at) = tokio::sync::oneshot::channel();
        questions.spawn(serve_and_say(endpoint, listen.parse().unwrap(), Some(bound)));
        let at: SocketAddr = at.blocking_recv().unwrap();
        (if at.ip().is_unspecified() { SocketAddr::from(([127, 0, 0, 1], at.port())) } else { at }, questions)
    }

    #[test]
    fn a_reader_that_serves_has_said_where_its_questions_are_answered() {
        let endpoint = endpoint(Limits::default());
        assert!(endpoint.engine.reads.home.get().is_none());
        let (_, questions) = served(endpoint.clone(), 1);
        // What works for every question's reads, as the task that gives
        // the reads waiting at a table's pace their times does, runs on
        // the threads the questions are answered on from then on, and
        // not on whichever runtime a read first waited on.
        assert!(endpoint.engine.reads.home.get().is_some());
        drop(questions);
    }

    /// The line of the scans' room has its timer where the questions are
    /// answered, as the paces have their task: a reader that serves has
    /// told its room so, and not its reads alone.
    #[test]
    fn the_scans_room_of_a_reader_that_serves_has_its_timer_where_the_questions_are_answered() {
        use crate::parquet_io::RoomShare;
        let endpoint = endpoint_of(Limits::default(), crate::Options { scans_memory_bytes: 64 << 10, ..crate::Options::default() });
        let room = endpoint.engine.scan_room.clone().expect("the scans' room");
        let (_, questions) = served(endpoint.clone(), 1);
        // A runtime of one thread that is not the reader's, as the long
        // questions' own is. On it a question takes fourteen of the
        // room's sixteen pieces, and a row group of another that needs
        // four comes and waits: the look at the line that sets the timer
        // for what time alone brings is that thread's, which is then
        // kept at other work.
        let other = tokio::runtime::Builder::new_multi_thread().worker_threads(1).enable_all().build().unwrap();
        let (holds, waits): (Arc<RoomShare>, Arc<RoomShare>) = Default::default();
        let held = other.block_on(room.take_of(56 << 10, &holds, &holds.reading())).expect("room for the first");
        let waiting = other.spawn({
            let (room, waits) = (room.clone(), waits.clone());
            async move { room.take_of(16 << 10, &waits, &waits.reading()).await }
        });
        let came = Instant::now();
        while room.free_and_waiting().1 == 0 {
            assert!(came.elapsed() < Duration::from_secs(5), "the row group does not wait");
            std::thread::sleep(Duration::from_millis(1));
        }
        let taken = every_thread_taken(&other, 1);
        // Half a second on, with nothing given back, the room held is
        // taken to be stuck: the timer rang on the reader's thread.
        while room.stuck() == 0 {
            assert!(came.elapsed() < Duration::from_secs(5), "no timer rang for the line while the thread that looked at it was at other work");
            std::thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(room.stuck(), 56 << 10);
        // How late it rang is among what the reader says of itself.
        assert!(endpoint.engine.totals()["scans_late_us"].is_u64());
        drop(taken);
        drop(held);
        drop(other.block_on(waiting).unwrap().expect("room for the one that waited"));
        assert_eq!(room.free_and_waiting(), (room.most(), 0));
        crate::joined::end(questions, Duration::from_secs(2));
    }

    /// The threads taken by [`every_thread_taken`], given back when this is
    /// let go of: also by a test that ends early, whose threads would not
    /// end otherwise.
    pub(super) struct Taken(Arc<std::sync::atomic::AtomicBool>);

    impl Drop for Taken {
        fn drop(&mut self) {
            self.0.store(false, Relaxed);
        }
    }

    /// Every one of `threads` threads taken by work that does not give it
    /// up until what is returned is let go of.
    pub(super) fn every_thread_taken(questions: &tokio::runtime::Runtime, threads: usize) -> Taken {
        every_thread_of(questions.handle(), threads)
    }

    /// The same of the runtime `questions` is the handle of.
    ///
    /// The tasks are begun one at a time, each when the one before it has
    /// begun, so that a thread that comes for one finds it alone among
    /// them on the queue the threads share. Begun together, two may be
    /// taken by one thread, which runs the first and keeps the second on
    /// its own queue (tokio takes more than one from the shared queue
    /// where more than one waits). The first never gives its thread up,
    /// and tokio does not promise that another thread comes for what
    /// waits behind it: a thread that is not let look for work, another
    /// being counted as looking, goes to sleep without a look, and the
    /// one that found the work wakes another only if one sleeps at that
    /// moment. Then this waited for ever for the second to begin, which
    /// was seen once. A task that waits alone on the shared queue, with a
    /// thread free, is found: that much tokio does promise.
    pub(super) fn every_thread_of(questions: &tokio::runtime::Handle, threads: usize) -> Taken {
        let taken = Arc::new(std::sync::atomic::AtomicBool::new(true));
        let begun = Arc::new(AtomicU64::new(0));
        for nth in 1..=threads as u64 {
            questions.spawn({
                let (taken, begun) = (taken.clone(), begun.clone());
                async move {
                    begun.fetch_add(1, Relaxed);
                    while taken.load(Relaxed) {
                        std::hint::spin_loop();
                    }
                }
            });
            while begun.load(Relaxed) < nth {
                std::thread::sleep(Duration::from_millis(1));
            }
        }
        Taken(taken)
    }

    /// A reader let go of while every thread of its long questions is at
    /// work is gone when their end has been waited for as long as it is,
    /// and not when they end; and one whose threads have nothing to do does
    /// not wait for as long. Its last holder may be a thread of a runtime.
    #[test]
    fn a_reader_is_gone_in_its_time_with_every_long_thread_at_work() {
        let settings = crate::lanes::Settings { long_bytes: 1, threads: 2, ..Default::default() };
        let engine = || Engine::with_catalog(&[], &crate::Options { lanes: settings.clone(), io_threads: 1, ..crate::Options::default() }, None).unwrap();
        let let_go = |engine: Engine| {
            let holds = tokio::runtime::Builder::new_multi_thread().worker_threads(1).build().unwrap();
            holds.block_on(async {
                tokio::spawn(async move {
                    let began = Instant::now();
                    drop(engine);
                    began.elapsed()
                })
                .await
                .unwrap()
            })
        };
        let at_work = engine();
        let taken = every_thread_of(at_work.lanes().threads().unwrap(), 2);
        let took = let_go(at_work);
        assert!(took >= crate::joined::WITHIN && took < crate::joined::WITHIN * 5, "{took:?}");
        drop(taken);
        let took = let_go(engine());
        assert!(took < crate::joined::WITHIN, "{took:?}");
    }

    /// What is sent back to `request` on a connection of its own, to its end.
    pub(super) fn over_the_wire(at: SocketAddr, request: String) -> String {
        use std::io::{Read, Write};
        let mut stream = std::net::TcpStream::connect(at).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(30))).unwrap();
        stream.write_all(request.as_bytes()).unwrap();
        let mut reply = Vec::new();
        let _ = stream.read_to_end(&mut reply);
        String::from_utf8_lossy(&reply).into_owned()
    }

    pub(super) fn get(path: &str) -> String {
        format!("GET {path} HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\n\r\n")
    }

    pub(super) fn post(accept: &str, body: &str) -> String {
        format!("POST /api/v1/sql HTTP/1.1\r\nhost: localhost\r\nconnection: close\r\naccept: {accept}\r\ncontent-type: application/json\r\ncontent-length: {}\r\n\r\n{body}", body.len())
    }

    #[test]
    fn requests_are_taken_and_refused_while_questions_have_every_thread() {
        let (at, questions) = served_on(2, Limits { at_once: Some(1), ..Limits::default() });
        let taken = every_thread_taken(&questions, 2);
        let began = Instant::now();
        for path in ["/readyz", "/metrics", "/stats", "/held"] {
            let reply = over_the_wire(at, get(path));
            assert!(reply.starts_with("HTTP/1.1 200"), "{path}: {reply}");
        }
        assert!(over_the_wire(at, get("/nowhere")).starts_with("HTTP/1.1 404"));
        assert!(over_the_wire(at, post("application/json", "not a question")).starts_with("HTTP/1.1 400"));
        // A question is taken, and waits for a thread. One more is told to come back, at once.
        let first = std::thread::spawn(move || over_the_wire(at, post("application/json", r#"{"query": "select 7 as seven"}"#)));
        let under_way = || over_the_wire(at, get("/metrics")).contains("siglake_query_questions_under_way 1\n");
        while !under_way() {
            assert!(began.elapsed() < Duration::from_secs(5), "the question was not taken");
            std::thread::sleep(Duration::from_millis(5));
        }
        let second = over_the_wire(at, post("application/json", r#"{"query": "select 8 as eight"}"#));
        assert!(second.starts_with("HTTP/1.1 503") && second.contains(r#""kind":"busy""#), "{second}");
        assert!(began.elapsed() < Duration::from_secs(5), "{:?}", began.elapsed());
        // With a thread to be answered on, the first is.
        drop(taken);
        let first = first.join().unwrap();
        assert!(first.starts_with("HTTP/1.1 200") && first.contains(r#""seven":7"#), "{first}");
        crate::joined::end(questions, Duration::from_secs(2));
    }

    pub(super) fn under_way(at: SocketAddr, questions: u64) -> bool {
        over_the_wire(at, get("/metrics")).contains(&format!("siglake_query_questions_under_way {questions}\n"))
    }

    #[test]
    fn a_question_is_told_that_its_time_is_over_while_questions_have_every_thread() {
        let (at, questions) = served_on(2, Limits::default());
        let taken = every_thread_taken(&questions, 2);
        for accept in ["application/json", "application/x-ndjson", "text/csv"] {
            let began = Instant::now();
            let reply = over_the_wire(at, post(accept, r#"{"query": "select 7 as seven", "timeout_ms": 300}"#));
            assert!(reply.starts_with("HTTP/1.1 504") && reply.contains(r#""kind":"time""#) && reply.contains("after 300 ms"), "{accept}: {reply}");
            assert!((Duration::from_millis(300)..Duration::from_millis(1500)).contains(&began.elapsed()), "{accept}: {:?}", began.elapsed());
        }
        // Counted as out of time, and as under way until a thread is free to let each go.
        let metrics = over_the_wire(at, get("/metrics"));
        assert!(metrics.contains("siglake_query_questions_out_of_time 3\n") && metrics.contains("siglake_query_questions_under_way 3\n"), "{metrics}");
        drop(taken);
        let freed = Instant::now();
        while !under_way(at, 0) {
            assert!(freed.elapsed() < Duration::from_secs(2), "still under way");
            std::thread::sleep(Duration::from_millis(5));
        }
        let metrics = over_the_wire(at, get("/metrics"));
        assert!(metrics.contains("siglake_query_questions 3\n") && metrics.contains("siglake_query_questions_failed 3\n"), "{metrics}");
        crate::joined::end(questions, Duration::from_secs(2));
    }

    #[test]
    fn an_answer_whose_rows_are_flowing_is_told_that_its_time_is_over_while_questions_have_every_thread() {
        let (at, questions) = served_on(2, Limits::default());
        let began = Instant::now();
        let asking = std::thread::spawn(move || over_the_wire(at, post("application/x-ndjson", r#"{"query": "select value from generate_series(1, 1000000000000)", "timeout_ms": 1000}"#)));
        while !under_way(at, 1) {
            assert!(began.elapsed() < Duration::from_secs(5), "the question was not taken");
            std::thread::sleep(Duration::from_millis(5));
        }
        // Rows flow; then the threads they are read on are taken.
        std::thread::sleep(Duration::from_millis(200));
        let taken = every_thread_taken(&questions, 2);
        assert!(began.elapsed() < Duration::from_millis(900), "{:?}", began.elapsed());
        // The last of the reply, before the end HTTP gives a body sent in parts.
        let reply = asking.join().unwrap();
        let last = reply.trim_end().trim_end_matches('0').trim_end().lines().last().unwrap_or_default();
        assert!(reply.starts_with("HTTP/1.1 200") && last.starts_with(r#"{"error":"#) && last.contains(r#""kind":"time""#) && last.contains("after 1000 ms"), "{last}");
        assert!((Duration::from_millis(1000)..Duration::from_millis(2500)).contains(&began.elapsed()), "{:?}", began.elapsed());
        assert!(over_the_wire(at, get("/metrics")).contains("siglake_query_questions_out_of_time 1\n"));
        drop(taken);
        let freed = Instant::now();
        while !under_way(at, 0) {
            assert!(freed.elapsed() < Duration::from_secs(2), "still under way");
            std::thread::sleep(Duration::from_millis(5));
        }
        // Said once, by the threads that take requests.
        assert!(over_the_wire(at, get("/metrics")).contains("siglake_query_questions_out_of_time 1\n"));
        crate::joined::end(questions, Duration::from_secs(2));
    }

    #[test]
    fn a_question_whose_asker_has_gone_is_ended() {
        use std::io::Write;
        let (at, questions) = served_on(2, Limits::default());
        // A sum that would take hours, with no row to send until it ends; and rows that flow for hours.
        // In every form an answer is sent in: before the reply has begun, and with it under way.
        let (sum, rows) = ("select sum(value % 7) as n from generate_series(1, 1000000000000)", "select value from generate_series(1, 1000000000000)");
        let asked = [
            ("application/json", sum),
            ("application/x-ndjson", sum),
            ("application/x-ndjson", rows),
            ("text/csv", sum),
            ("text/csv", rows),
            ("application/vnd.apache.arrow.stream", sum),
            ("application/vnd.apache.arrow.stream", rows),
            ("application/vnd.apache.parquet", sum),
            ("application/vnd.apache.parquet", rows),
        ];
        for (accept, query) in asked {
            let mut asker = std::net::TcpStream::connect(at).unwrap();
            asker.write_all(post(accept, &format!(r#"{{"query": "{query}"}}"#)).replace("connection: close\r\n", "").as_bytes()).unwrap();
            let began = Instant::now();
            while !under_way(at, 1) {
                assert!(began.elapsed() < Duration::from_secs(5), "{accept}: the question was not taken");
                std::thread::sleep(Duration::from_millis(5));
            }
            std::thread::sleep(Duration::from_millis(100));
            drop(asker);
            let gone = Instant::now();
            while !under_way(at, 0) {
                assert!(gone.elapsed() < Duration::from_secs(2), "{accept}: {query} is under way {:?} after its asker went", gone.elapsed());
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        let metrics = over_the_wire(at, get("/metrics"));
        let asked = asked.len();
        assert!(metrics.contains(&format!("siglake_query_questions {asked}\n")) && metrics.contains(&format!("siglake_query_questions_failed {asked}\n")) && metrics.contains("siglake_query_questions_out_of_time 0\n"), "{metrics}");
        crate::joined::end(questions, Duration::from_secs(2));
    }

    /// And that is an end at which the reader lets go of what it holds
    /// past its allowance ([`crate::settle`]), as the end of a question
    /// answered is: here the footers held before a question that reads
    /// none, asked over the wire, whose asker goes before any reply.
    #[test]
    fn a_question_whose_asker_has_gone_is_an_end_that_settles() {
        use crate::settle::tests as settle;
        use std::io::Write;
        let questions = tokio::runtime::Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap();
        let engine = Arc::new(questions.block_on(async {
            let engine = settle::reader("ends-asker-gone-served", settle::a_byte()).await;
            settle::holding(&engine).await;
            engine
        }));
        let (before, begun) = (settle::done(&engine), settle::begun(&engine));
        let (bound, at) = tokio::sync::oneshot::channel();
        questions.spawn(serve_and_say(Endpoint::new(engine.clone(), None, true, Limits::default()), "127.0.0.1:0".parse().unwrap(), Some(bound)));
        let at = at.blocking_recv().unwrap();
        let mut asker = std::net::TcpStream::connect(at).unwrap();
        asker.write_all(post("application/json", r#"{"query": "select sum(value % 7) as n from generate_series(1, 1000000000000)"}"#).replace("connection: close\r\n", "").as_bytes()).unwrap();
        // Taken up by the reader, not only by the server: a question whose asker goes before that has no end, having had no beginning.
        let began = Instant::now();
        while !under_way(at, 1) || settle::begun(&engine) == begun {
            assert!(began.elapsed() < settle::LONG, "the question was not taken up");
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!((settle::done(&engine), settle::held(&engine)), (before, settle::FILES as usize), "under way");
        drop(asker);
        let gone = Instant::now();
        while settle::done(&engine) == before {
            assert!(gone.elapsed() < settle::LONG, "nothing was let go of after the asker went: the server counts none under way, {}", under_way(at, 0));
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!((settle::done(&engine) - before, settle::held(&engine)), (1, 0));
        crate::joined::end(questions, Duration::from_secs(2));
    }

    #[test]
    fn a_question_let_go_of_is_refused_memory_before_its_tasks_have_ended() {
        use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
        use std::io::{Read, Write};
        let endpoint = endpoint(Limits { rows: None, ..Limits::default() });
        let (at, questions) = served(endpoint.clone(), 2);
        // Rows at once, and then numbers held to be told apart for as long as the question is worked on, which is hours.
        let query = "select value as n from generate_series(1, 100000) union all select count(distinct value % 200000) as n from generate_series(1, 1000000000000)";
        for timed in [false, true] {
            let limit = if timed { r#", "timeout_ms": 2000"# } else { "" };
            let mut asker = std::net::TcpStream::connect(at).unwrap();
            asker.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
            asker.write_all(post("application/x-ndjson", &format!(r#"{{"query": "{query}"{limit}}}"#)).as_bytes()).unwrap();
            // Its reply has begun, and it holds memory.
            let mut first = [0u8; 12];
            asker.read_exact(&mut first).unwrap();
            assert_eq!(&first, b"HTTP/1.1 200");
            let began = Instant::now();
            while endpoint.engine.questions_memory() == 0 {
                assert!(began.elapsed() < Duration::from_secs(5), "the question holds nothing");
                std::thread::sleep(Duration::from_millis(2));
            }
            // From here on its tasks have no thread: none of them can end, or be ended.
            let taken = every_thread_taken(&questions, 2);
            assert_eq!(endpoint.engine.questions_memory_returning(), 0);
            match timed {
                // Its time over: the threads that take requests say so, as its asker reads, and let go of it.
                true => {
                    let mut reply = Vec::new();
                    let _ = asker.read_to_end(&mut reply);
                    let reply = String::from_utf8_lossy(&reply);
                    assert!(reply.contains(r#""kind":"time""#), "{}", &reply[reply.len().saturating_sub(300)..]);
                }
                // Its asker gone.
                false => drop(asker),
            }
            // Let go of at once: what it holds is on its way back and it is given no more, with its tasks where they were.
            let gone = Instant::now();
            while endpoint.engine.questions_memory_returning() == 0 {
                assert!(gone.elapsed() < Duration::from_secs(5), "the question was not let go of (its time over: {timed})");
                std::thread::sleep(Duration::from_millis(2));
            }
            assert!(under_way(at, 1), "its time over: {timed}");
            let own = endpoint.engine.gone.let_go().into_iter().find(|own| own.held() > 0).expect("a question let go of that holds memory");
            assert_eq!((own.held(), endpoint.engine.questions_memory()), (endpoint.engine.questions_memory_returning(), endpoint.engine.questions_memory_returning()));
            let pool: Arc<dyn MemoryPool> = own;
            let refused = MemoryConsumer::new("a step of it").register(&pool).try_grow(1).expect_err("a question let go of was given more");
            assert!(crate::held::LetGo::said(&refused), "{refused}");
            drop(pool);
            // With threads again its tasks are ended, and what it held is back.
            drop(taken);
            let ended = Instant::now();
            while !under_way(at, 0) || endpoint.engine.questions_memory() > 0 {
                assert!(ended.elapsed() < Duration::from_secs(10), "its time over: {timed}: {} bytes held {:?} after its tasks had threads again", endpoint.engine.questions_memory(), ended.elapsed());
                std::thread::sleep(Duration::from_millis(5));
            }
            assert_eq!(endpoint.engine.questions_memory_returning(), 0);
        }
        // Neither was a question out of memory; one was out of time.
        let metrics = over_the_wire(at, get("/metrics"));
        assert!(metrics.contains("siglake_query_questions 2\n") && metrics.contains("siglake_query_questions_failed 2\n") && metrics.contains("siglake_query_questions_out_of_memory 0\n") && metrics.contains("siglake_query_questions_out_of_time 1\n"), "{metrics}");
        crate::joined::end(questions, Duration::from_secs(2));
    }

    /// A question asked of the server that reads a table, let go of by
    /// the threads that take requests while every thread its work could
    /// be ended on is at other work: its asker gone or, where it is
    /// `timed`, its time over, with its reply whole (`accept` is JSON) or
    /// in parts. In that moment its row groups that waited for room are
    /// out of the line and its scans' reads that waited at the table's
    /// pace have no turn there, with every task of it where it was.
    ///
    /// With `long_threads`, the reader has that many threads of the long
    /// questions' own, the question is a long one, and those threads are
    /// taken as well: its rows are read there. With `call`, it is asked
    /// as that writes the request for it, a tool's call, whose answer is
    /// read inside the reader where questions are answered.
    ///
    /// A reply in parts whose question's time is over is ended by the
    /// watch on that time, and by nothing else here: the rows that come
    /// at once are more than a connection takes unasked, the asker takes
    /// none of them until the question has been seen to be let go of, and
    /// a reply that is not taken to its end is not let go of before
    /// [`Limits::taken`], thirty seconds later. Then the asker takes what
    /// was made, and its last line says that the time was over: the reply
    /// was there to be taken all the while.
    pub(super) fn a_question_that_reads_is_let_go_of_with_no_thread_to_end_it(named: &str, accept: &str, timed: bool, long_threads: usize, call: Option<&dyn Fn(&str) -> String>) {
        use crate::short::tests::{made, put_as, records};
        use siglake::parquet_out::ParquetOptions;
        use std::io::{Read, Write};
        const LIMIT: Duration = Duration::from_millis(5000);
        // In parts, of the reader's own address, and timed: the watch's.
        let watched = timed && accept != "application/json" && call.is_none();
        let dir = std::env::temp_dir().join(format!("siglake-server-let-go-{named}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        // Four files of one row group each, with a long text in every
        // row: more than half a megabyte of it in a row group.
        let making = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        let logs = making.block_on(async {
            let (logs, store, mut table) = made(&dir, "logs").await;
            for file in 0..4 {
                put_as(&store, &mut table, &format!("f{file}"), &records(file * 500, 500, "prompt"), siglake::batch::Shape::Otel, true, &ParquetOptions { row_group_rows: 500, ..ParquetOptions::default() }).await;
            }
            logs
        });
        drop(making);
        // Room for one row group at a time, and a pace of half a megabyte
        // a second with nothing at once: what the plan's making reads of
        // the four files is a second of it, and each row group more than
        // a second more.
        // A question that reads anything is a long one where the long
        // questions have threads of their own.
        let lanes = match long_threads {
            0 => crate::lanes::Settings::default(),
            threads => crate::lanes::Settings { long_bytes: 1, threads, ..crate::lanes::Settings::default() },
        };
        let options = crate::Options { scans_memory_bytes: 1, target_partitions: 4, store_bytes_a_second: 512 << 10, store_burst_bytes: 0, lanes, ..crate::Options::default() };
        let engine = Arc::new(Engine::with_catalog(&[("logs".to_string(), logs)], &options, None).unwrap());
        let endpoint = Endpoint::new(engine.clone(), None, true, Limits { rows: None, ..Limits::default() });
        let room = engine.scan_room.clone().expect("the scans' room");
        let (at, questions) = served(endpoint.clone(), 2);
        // Rows at once, with which a reply in parts begins, and two scans
        // of every row's long text. For the watch, rows at once that an
        // asker who takes none leaves in the reader: tens of megabytes as
        // they are written, where a connection takes a few unasked.
        let at_once = if watched { 5_000_000 } else { 1_000 };
        let query = format!("select value as n from generate_series(1, {at_once}) union all select count(*) as n from logs where length(log_attributes['prompt']) > 100000 union all select count(*) as n from logs where length(log_attributes['prompt']) > 100001");
        let limit = if timed { format!(r#", "timeout_ms": {}"#, LIMIT.as_millis()) } else { String::new() };
        let mut asker = std::net::TcpStream::connect(at).unwrap();
        asker.set_read_timeout(Some(Duration::from_secs(20))).unwrap();
        let asked = Instant::now();
        let request = match call {
            Some(call) => call(&query),
            None => post(accept, &format!(r#"{{"query": "{query}"{limit}}}"#)),
        };
        asker.write_all(request.as_bytes()).unwrap();
        if accept != "application/json" && call.is_none() {
            let mut first = [0u8; 12];
            asker.read_exact(&mut first).unwrap();
            assert_eq!(&first, b"HTTP/1.1 200");
        }
        // The row groups of it that wait for room, and the reads of its
        // scans that wait at the pace and have a turn there.
        let waits = || (room.free_and_waiting().1, engine.reads.scans_reads_with_a_turn());
        // And where it is a call's, its answer is being read where
        // questions are answered: two pieces of work there, the reading
        // of the rows and of the answer.
        let both = || matches!(waits(), (row_groups, reads) if row_groups > 0 && reads > 0) && (call.is_none() || endpoint.work_run.load(Relaxed) == 2);
        // It has some of each, and from then on its tasks have no thread:
        // none of them can end, or be ended. The task that gives the
        // reads at the pace their times is on those threads as well.
        let every_thread = || (every_thread_taken(&questions, 2), engine.lanes().threads().map(|long| every_thread_of(long, long_threads)));
        let taken = loop {
            while !both() {
                assert!(asked.elapsed() < LIMIT - Duration::from_millis(500), "{named}: {:?} row groups and reads of the question wait, {:?} after it was asked and with {:?} requests and bytes asked of the store", waits(), asked.elapsed(), engine.reads.snapshot());
                std::thread::sleep(Duration::from_millis(1));
            }
            let taken = every_thread();
            if both() {
                break taken;
            }
            drop(taken);
        };
        let waited = waits();
        assert!(asked.elapsed() < LIMIT - Duration::from_millis(200), "{named}: its threads were taken {:?} after it was asked", asked.elapsed());
        assert!(under_way(at, 1), "{named}");
        // What the asker is sent, to its end: that the time was over.
        let told_its_time = |mut asker: std::net::TcpStream| {
            let mut reply = Vec::new();
            let _ = asker.read_to_end(&mut reply);
            let reply = String::from_utf8_lossy(&reply);
            let last: String = reply.chars().rev().take(300).collect::<Vec<_>>().into_iter().rev().collect();
            assert!(reply.contains(r#""kind":"time""#) && asked.elapsed() >= LIMIT, "{named}: {last} after {:?}", asked.elapsed());
        };
        let held = match (timed, watched) {
            // Its time over, and its reply in parts: the watch says so
            // and lets go of it. Its asker takes nothing meanwhile.
            (true, true) => Some(asker),
            // Its time over: the threads that take requests say so, as
            // its asker reads, and let go of it.
            (true, false) => {
                told_its_time(asker);
                None
            }
            // Its asker gone.
            (false, _) => {
                drop(asker);
                None
            }
        };
        // Let go of at once, and by the watch when the question's time
        // is over: no row group of it waits, and no read of its scans
        // has a turn at the pace.
        let gone = Instant::now();
        let by = if watched { asked + LIMIT + Duration::from_secs(5) } else { gone + Duration::from_secs(5) };
        while waits() != (0, 0) {
            assert!(Instant::now() < by, "{named}: {:?} row groups and reads of the question wait {:?} after it was let go of, of {waited:?}", waits(), gone.elapsed());
            std::thread::sleep(Duration::from_millis(1));
        }
        // No thread came to it meanwhile: it is under way still, and the
        // row group that was being read has its room.
        assert!(under_way(at, 1), "{named}");
        assert_eq!(room.free_and_waiting(), (0, 0), "{named}");
        // The watch's: not before the question's time, and with the
        // reply not taken, which its asker takes now.
        if let Some(asker) = held {
            assert!(asked.elapsed() >= LIMIT, "{named}: let go of {:?} after it was asked", asked.elapsed());
            told_its_time(asker);
        }
        // With threads again its tasks are ended, and nothing of it is
        // left.
        drop(taken);
        let ended = Instant::now();
        while !under_way(at, 0) || room.free_and_waiting() != (room.most(), 0) || engine.questions_memory() > 0 {
            assert!(ended.elapsed() < Duration::from_secs(10), "{named}: {:?} of the room free and waiting {:?} after its tasks had threads again", room.free_and_waiting(), ended.elapsed());
            std::thread::sleep(Duration::from_millis(5));
        }
        assert_eq!(engine.reads.scans_reads_with_a_turn(), 0, "{named}");
        crate::joined::end(questions, Duration::from_secs(2));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn what_a_question_reads_is_let_go_of_when_its_asker_goes_while_questions_have_every_thread() {
        a_question_that_reads_is_let_go_of_with_no_thread_to_end_it("asker", "application/json", false, 0, None);
    }

    #[test]
    fn what_a_question_reads_is_let_go_of_when_the_watch_ends_its_reply_in_parts_while_questions_have_every_thread() {
        a_question_that_reads_is_let_go_of_with_no_thread_to_end_it("watch", "application/x-ndjson", true, 0, None);
    }

    #[test]
    fn what_a_question_reads_is_let_go_of_when_the_time_of_its_whole_reply_is_over_while_questions_have_every_thread() {
        a_question_that_reads_is_let_go_of_with_no_thread_to_end_it("whole", "application/json", true, 0, None);
    }

    /// The same of a long question on a reader whose long questions have
    /// a thread of their own, which is taken with the rest: what reads
    /// its rows there is not ended, and has no turn.
    #[test]
    fn what_a_long_question_reads_is_let_go_of_when_its_asker_goes_while_the_long_questions_thread_is_taken_too() {
        a_question_that_reads_is_let_go_of_with_no_thread_to_end_it("long", "application/json", false, 1, None);
    }

    #[test]
    fn a_failure_known_before_the_time_is_over_is_told_as_itself_while_questions_have_every_thread() {
        // On two streams, however many processors there are. The rows of `late` are made 8,192 at a time and dealt
        // to the streams in turn, and of the streams whichever is ready is read first. The rows with the hundred
        // thousandth among them are the thirteenth so dealt: of two streams, six of the same one's come before
        // them. Of thirteen or more they would be the first of theirs, and the failure may then be read before any
        // row, which is told with a status and rightly.
        let endpoint = endpoint_of(Limits { rows: None, ..Limits::default() }, crate::Options { questions_memory_bytes: 8 << 20, target_partitions: 2, ..crate::Options::default() });
        let (at, questions) = served(endpoint.clone(), 2);
        // What each question held is held by a task that is slow to end for longer than the question may take:
        // its reply waits until the question's time is over.
        *endpoint.engine.held_after.lock().unwrap() = Some((1 << 20, Duration::from_secs(8)));
        let limit = Duration::from_secs(3);
        // More to tell apart than questions may hold, refused before any row; and a number divided by nothing
        // in its hundred thousandth row, after rows of the answer have been sent.
        let apart = r#"{"query": "select count(distinct value % 50000000) as n from generate_series(1, 50000000)", "timeout_ms": 3000}"#;
        let late = r#"{"query": "select 10 / (100000 - value) as n from generate_series(1, 200000)", "timeout_ms": 3000}"#;
        // And an answer that cannot be written in the form asked for: at its beginning, before any reply, and
        // at its second batch of rows, after rows of it have been sent.
        let plain = r#"{"query": "select value from generate_series(1, 200000)", "timeout_ms": 3000}"#;
        let asked = [
            ("application/json", apart, "HTTP/1.1 507", r#""kind":"memory""#, None),
            ("application/x-ndjson", apart, "HTTP/1.1 507", r#""kind":"memory""#, None),
            ("application/x-ndjson", late, "HTTP/1.1 200", r#""kind":"question""#, None),
            ("application/x-ndjson", plain, "HTTP/1.1 500", r#""kind":"failed""#, Some(0)),
            ("application/x-ndjson", plain, "HTTP/1.1 200", r#""kind":"failed""#, Some(2)),
        ];
        // Each is asked, and what was not as it should be is said together.
        let mut wrong: Vec<String> = Vec::new();
        for (before, (accept, body, status, kind, fails_at)) in asked.into_iter().enumerate() {
            *endpoint.writing_fails_at.lock().unwrap() = fails_at;
            let began = Instant::now();
            let asking = std::thread::spawn(move || over_the_wire(at, post(accept, body)));
            // Why there is no answer is known, and the reply waits.
            while endpoint.engine.memory_waited().replies <= before as u64 {
                assert!(began.elapsed() < limit - Duration::from_millis(500), "{accept}: no reply waited before the time was over");
                std::thread::sleep(Duration::from_millis(2));
            }
            // From here on the question's work has no thread, across the end of its time: the threads that
            // take requests come to it, and say what is known.
            let taken = every_thread_taken(&questions, 2);
            let reply = asking.join().unwrap();
            let last = &reply[reply.len().saturating_sub(400)..];
            if !(reply.starts_with(status) && last.contains(kind) && !last.contains(r#""kind":"time""#)) {
                wrong.push(format!("{accept}, to be told {status} {kind}: {} ... {last}", &reply[..reply.len().min(20)]));
            }
            assert!(began.elapsed() >= limit, "{accept}: told after {:?}", began.elapsed());
            drop(taken);
            let freed = Instant::now();
            while !under_way(at, 0) {
                assert!(freed.elapsed() < Duration::from_secs(5), "{accept}: still under way");
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        // Counted as what they were told: none out of time.
        let metrics = over_the_wire(at, get("/metrics"));
        if !(metrics.contains("siglake_query_questions 5\n") && metrics.contains("siglake_query_questions_failed 5\n") && metrics.contains("siglake_query_questions_out_of_memory 2\n") && metrics.contains("siglake_query_questions_out_of_time 0\n")) {
            wrong.push(format!("the counts: {}", metrics.lines().filter(|line| line.starts_with("siglake_query_questions") && !line.contains("seconds")).collect::<Vec<_>>().join(", ")));
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        crate::joined::end(questions, Duration::from_secs(2));
    }

    #[test]
    fn a_failure_is_counted_when_it_is_known_and_nothing_a_question_yields_after_its_asker_has_gone() {
        use std::io::Write;
        let endpoint = endpoint_of(Limits { rows: None, ..Limits::default() }, crate::Options { questions_memory_bytes: 8 << 20, ..crate::Options::default() });
        let (at, questions) = served(endpoint.clone(), 2);
        let apart = r#"{"query": "select count(distinct value % 50000000) as n from generate_series(1, 50000000)"}"#;
        let counts = || {
            let metrics = over_the_wire(at, get("/metrics"));
            ["siglake_query_questions ", "siglake_query_questions_failed ", "siglake_query_questions_out_of_memory "].map(|name| metrics.lines().find_map(|line| line.strip_prefix(name)?.parse::<u64>().ok()).unwrap_or_else(|| panic!("{name} in {metrics}")))
        };
        let ask = || {
            let mut asker = std::net::TcpStream::connect(at).unwrap();
            asker.write_all(post("application/json", apart).replace("connection: close\r\n", "").as_bytes()).unwrap();
            asker
        };
        let ended = |what: &str| {
            let gone = Instant::now();
            while !under_way(at, 0) {
                assert!(gone.elapsed() < Duration::from_secs(10), "{what}: still under way");
                std::thread::sleep(Duration::from_millis(5));
            }
        };
        // Refused for memory while its asker is there: counted then, with the reply still to come, which waits
        // for what a task that is slow to end holds. The asker goes in that wait, and it stays counted.
        *endpoint.engine.held_after.lock().unwrap() = Some((1 << 20, Duration::from_secs(3)));
        let asker = ask();
        let began = Instant::now();
        while endpoint.engine.memory_waited().replies == 0 {
            assert!(began.elapsed() < Duration::from_secs(20), "no reply waited");
            std::thread::sleep(Duration::from_millis(2));
        }
        let mut wrong: Vec<String> = Vec::new();
        let known = (counts()[2], endpoint.telling.told.load(Relaxed));
        if known != (1, 1) {
            wrong.push(format!("while the reply waits, out of memory and told: {known:?}"));
        }
        drop(asker);
        ended("its asker went while the reply waited");
        if counts() != [1, 1, 1] {
            wrong.push(format!("its asker went while the reply waited: ended, failed, out of memory {:?}", counts()));
        }
        let before = counts()[2];
        // Refused for memory, and its asker goes before the question's work has said so: what the question
        // yields after the reader let go of it is no one's answer, and is not a question out of memory.
        // The telling is held at a gate before it is counted, until the reader has let go of the question
        // for its asker's going: no clock decides which comes first. The question holds its megabyte still,
        // by which the reader keeps count of it among those it has let go of.
        let before_it = endpoint.engine.gone.let_go();
        endpoint.telling.before.shut();
        let asker = ask();
        endpoint.telling.before.come(2);
        drop(asker);
        let gone = Instant::now();
        while !endpoint.engine.gone.let_go().iter().any(|own| own.was_let_go() && !before_it.iter().any(|one| Arc::ptr_eq(one, own))) {
            assert!(gone.elapsed() < Duration::from_secs(20), "the reader did not let go of the question whose asker went");
            std::thread::sleep(Duration::from_millis(1));
        }
        drop(before_it);
        endpoint.telling.before.open();
        ended("its asker went before it was told");
        if counts() != [2, 2, before] {
            wrong.push(format!("its asker went before it was told: ended, failed, out of memory {:?}, where {before} were out of memory before it", counts()));
        }
        assert!(wrong.is_empty(), "{wrong:#?}");
        crate::joined::end(questions, Duration::from_secs(2));
    }

    /// A failure known in the moment the question's time is over: whoever
    /// says that the time is over says what was counted. The telling is
    /// held by the test between its count and its keeping. Were the two
    /// apart, an asker was told that the time was over and the question
    /// counted as out of memory.
    #[test]
    fn a_failure_known_in_the_moment_its_questions_time_is_over_is_told_as_it_was_counted() {
        let endpoint = endpoint(Limits::default());
        let counted = || (metric(&endpoint, "siglake_query_questions_out_of_memory"), metric(&endpoint, "siglake_query_questions_out_of_time"));
        let refused = || Unanswered::Memory(anyhow::anyhow!("more than questions may hold"));
        let known = Known::of(&endpoint);
        endpoint.telling.between.shut();
        let telling = std::thread::spawn({
            let (known, endpoint) = (known.clone(), endpoint.clone());
            move || known.tell(&endpoint.served, &Unanswered::Memory(anyhow::anyhow!("more than questions may hold")))
        });
        // Counted, and not yet kept: the question's time is over now.
        endpoint.telling.between.come(1);
        let (says, said) = std::sync::mpsc::channel();
        let saying = std::thread::spawn({
            let (known, endpoint) = (known.clone(), endpoint.clone());
            move || says.send(known.at_its_time(&endpoint.served, Duration::from_secs(1))).unwrap()
        });
        // Whoever says so waits for what is being told, however long the telling takes,
        let early = said.recv_timeout(Duration::from_millis(200)).ok();
        endpoint.telling.between.open();
        let told = early.unwrap_or_else(|| said.recv_timeout(Duration::from_secs(20)).expect("told when the time was over"));
        telling.join().unwrap();
        saying.join().unwrap();
        // and says the failure, which is what was counted.
        assert!(matches!(told, Unanswered::Memory(_)), "{told:?}");
        assert_eq!(counted(), (1, 0));
        // Where the time is over first, that is what is said and counted, and a failure known a moment later
        // is not counted beside it.
        let known = Known::of(&endpoint);
        assert!(matches!(known.at_its_time(&endpoint.served, Duration::from_secs(1)), Unanswered::Time(_)));
        known.tell(&endpoint.served, &refused());
        assert_eq!(counted(), (1, 1));
    }

    /// What a question yields after the reader has let go of it is counted
    /// as nothing and kept for no one, whatever it is: a true refusal for
    /// want of memory that is told only then, and what comes of the
    /// refusal that the let-go itself makes of what the question asks for
    /// next. That refusal is a failure and not want of memory, but a step
    /// may answer it in words of its own: a sort that may write to no disk
    /// and has one batch in hand says that memory is exhausted. Whoever
    /// then says, at the question's time, what its work knew says that the
    /// time is over.
    #[tokio::test]
    async fn what_a_question_yields_after_the_reader_let_go_of_it_is_counted_as_nothing() {
        use datafusion::execution::memory_pool::{MemoryConsumer, MemoryPool};
        let endpoint = endpoint_of(Limits::default(), crate::Options { questions_memory_bytes: 8 << 20, ..crate::Options::default() });
        let counted = |endpoint: &Endpoint| (metric(endpoint, "siglake_query_questions_out_of_memory"), metric(endpoint, "siglake_query_questions_out_of_time"));
        // Refused for want of memory, and told while its asker is there: a question out of memory.
        let (known, leave) = (Known::of(&endpoint), Arc::<crate::held::Leave>::default());
        let refused = crate::held::leaving(leave.clone(), async {
            let mine = endpoint.engine.mine();
            let pool: Arc<dyn MemoryPool> = mine.own();
            let refused = MemoryConsumer::new("a step of it").register(&pool).try_grow(16 << 20).expect_err("more than questions may hold");
            let why = Unanswered::of(refused);
            known.tell(&endpoint.served, &why);
            why
        })
        .await;
        assert!(matches!(refused, Unanswered::Memory(_)), "{refused:?}");
        assert_eq!(counted(&endpoint), (1, 0));
        // The same refusal, told when the reader has let go of the question for its asker's going: no one's
        // answer, and not counted.
        let (known, leave) = (Known::of(&endpoint), Arc::<crate::held::Leave>::default());
        leave.gone();
        crate::held::leaving(leave.clone(), async { known.tell(&endpoint.served, &refused) }).await;
        assert_eq!(counted(&endpoint), (1, 0));
        // Nor is it kept. Whoever says at the question's time what its work knew, on a thread of its own, says
        // that the time is over, which is so, and that is counted: not a question out of memory that no one
        // asks any longer.
        let said = known.at_its_time(&endpoint.served, Duration::from_secs(1));
        assert!(matches!(said, Unanswered::Time(_)), "{said:?}");
        assert_eq!(counted(&endpoint), (1, 1));
        // A question that holds a megabyte, with room for more, whose asker goes: what it asks for next is
        // refused by the let-go. That refusal is a failure, not want of memory. A step may answer it in words
        // of its own, though: a sort that may write to no disk and has one batch in hand says that memory is
        // exhausted (the step's own test holds that), which by its kind is a question out of memory. Told
        // after the let-go, and counted by whoever would have replied with it, it is counted as nothing all
        // the same, and is kept for no one.
        let (known, leave) = (Known::of(&endpoint), Arc::<crate::held::Leave>::default());
        let (refused, why) = crate::held::leaving(leave.clone(), async {
            let mine = endpoint.engine.mine();
            let pool: Arc<dyn MemoryPool> = mine.own();
            let step = MemoryConsumer::new("a step of it").register(&pool);
            step.try_grow(1 << 20).expect("within what questions may hold");
            leave.gone();
            let refused = step.try_grow(1).expect_err("a question let go of was given more");
            assert!(crate::held::LetGo::said(&refused), "{refused}");
            let why = Unanswered::of(datafusion::error::DataFusionError::ResourcesExhausted("Memory Exhausted while Sorting (DiskManager is disabled)".to_string()));
            known.tell(&endpoint.served, &why);
            known.count(&endpoint.served, &why);
            (Unanswered::of(refused), why)
        })
        .await;
        assert!(matches!(refused, Unanswered::Failed(_)), "{refused:?}");
        assert!(matches!(why, Unanswered::Memory(_)), "{why:?}");
        assert_eq!(counted(&endpoint), (1, 1));
        let said = known.at_its_time(&endpoint.served, Duration::from_secs(1));
        assert!(matches!(said, Unanswered::Time(_)), "{said:?}");
        assert_eq!((counted(&endpoint), endpoint.engine.questions_memory()), ((1, 2), 0));
    }

    /// What the watch says when a question's time is over is what its
    /// reply ends with where that word was not taken in time: that the
    /// time was over, where the watch said and counted that; and not that,
    /// where it said a failure the question's work knew by then, which is
    /// what the question was counted as. By a clock that the test steps.
    #[tokio::test(start_paused = true)]
    async fn a_reply_that_did_not_take_what_the_watch_said_ends_as_out_of_time_only_where_the_watch_said_so() {
        let endpoint = endpoint(Limits::default());
        let limit = Duration::from_secs(1);
        for known_before in [false, true] {
            let served = Arc::new(Served::default());
            let counted = |served: &Served| (served.out_of_memory.load(Relaxed), served.out_of_time.load(Relaxed));
            let known = Known::of(&endpoint);
            if known_before {
                known.tell(&served, &Unanswered::Memory(anyhow::anyhow!("more than questions may hold")));
            }
            // A part made and not taken, with room for no other: what the watch says is not taken either.
            let (parts, taken) = tokio::sync::mpsc::channel::<Part>(1);
            parts.send((Ok(Frame::data(Bytes::from_static(b"a part"))), false)).await.unwrap();
            let held = Arc::new(Mutex::new(Kept { taken: Some(taken), ..Kept::default() }));
            let reading = tokio::spawn(std::future::pending::<()>());
            let (said_so, timed) = (Arc::new(AtomicBool::new(false)), Arc::new(AtomicBool::new(false)));
            let watch = Watch {
                due: (tokio::time::Instant::now() + limit, limit),
                said_so: said_so.clone(),
                served: served.clone(),
                form: Form::Lines,
                parts: parts.downgrade(),
                kept: held.clone(),
                reading: Ending { task: reading.abort_handle(), question: Arc::default(), left: None },
                closing: None,
                taken: Duration::from_millis(40),
                timed: timed.clone(),
                known,
            };
            tokio::spawn(watched(watch)).await.unwrap();
            assert!(said_so.load(Relaxed) && kept(&held).taken.is_none(), "a failure known before: {known_before}");
            assert_eq!(counted(&served), if known_before { (1, 0) } else { (0, 1) }, "a failure known before: {known_before}");
            // The reply, taken up after all, ends short, and its last line says why.
            let end = End { form: Form::Lines, whole: Arc::default(), timed, limit: Some(limit), said_so, served: served.clone() };
            let last = match end.short() {
                Some(Ok(last)) => String::from_utf8(last.into_data().unwrap_or_default().to_vec()).unwrap(),
                _ => panic!("a failure known before: {known_before}: the reply had no last line"),
            };
            let kind = if known_before { r#""kind":"failed""# } else { r#""kind":"time""# };
            assert!(last.contains(kind), "a failure known before: {known_before}: {last}");
            // Counted once, as what the watch said.
            assert_eq!(counted(&served), if known_before { (1, 0) } else { (0, 1) }, "a failure known before: {known_before}");
        }
    }

    /// A reading that ended without a word, and whose question the watch
    /// then ended for its time: a reply taken up after that says that the
    /// time was over, which is what the question was counted as. By a
    /// clock that the test steps.
    #[tokio::test(start_paused = true)]
    async fn a_reply_whose_reading_ended_without_a_word_says_what_the_watch_ended_its_question_for() {
        let endpoint = endpoint(Limits { rows: None, ..Limits::default() });
        let limit = Duration::from_secs(1);
        let body = json!({"query": "select value from generate_series(1, 200000)", "timeout_ms": 1000}).to_string();
        // The reading ends after its second batch of rows, as one that panics does.
        *endpoint.reading_ends_after.lock().unwrap() = Some(2);
        let request = Request::post("/api/v1/sql").header("accept", "application/x-ndjson").body(Full::new(Bytes::from(body))).unwrap();
        let response = handle(endpoint.clone(), request).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut reply = response.into_body();
        let mut text: Vec<u8> = Vec::new();
        // Its asker takes the columns' names and those rows, and no more until the question's time is over.
        while text.iter().filter(|byte| **byte == b'\n').count() < 3 {
            match reply.frame().await {
                Some(Ok(part)) => text.extend_from_slice(&part.into_data().unwrap_or_default()),
                _ => panic!("the reply ended after {} bytes", text.len()),
            }
        }
        tokio::time::sleep(limit + LATE + Duration::from_millis(50)).await;
        while let Some(part) = reply.frame().await {
            match part {
                Ok(part) => text.extend_from_slice(&part.into_data().unwrap_or_default()),
                Err(_) => panic!("the reply was cut after {} bytes", text.len()),
            }
        }
        let text = String::from_utf8(text).unwrap();
        let last: Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
        assert_eq!((last["kind"].as_str(), last.get("row_count"), text.lines().count()), (Some("time"), None, 4), "{last}");
        *endpoint.reading_ends_after.lock().unwrap() = None;
        drop(reply);
        settled(&endpoint).await;
        assert_eq!((metric(&endpoint, "siglake_query_questions"), metric(&endpoint, "siglake_query_questions_failed"), metric(&endpoint, "siglake_query_questions_out_of_time")), (1, 1, 1));
    }

    #[test]
    fn what_is_on_its_way_back_is_said_as_no_more_than_what_is_held() {
        // Two looks a moment apart: between them what the questions let go of hold may have been counted more.
        assert_eq!((part_of(10usize, 4), part_of(10usize, 10), part_of(10usize, 12), part_of(0usize, 1)), (4, 10, 10, 0));
    }

    #[test]
    fn a_plan_and_a_list_of_tables_whose_asker_has_gone_are_not_worked_out() {
        use std::io::Write;
        let endpoint = endpoint(Limits::default());
        let (at, questions) = served(endpoint.clone(), 2);
        let explain = |query: &str| post("application/json", &format!(r#"{{"query": "{query}"}}"#)).replace("/api/v1/sql", "/api/v1/explain");
        let run = || endpoint.work_run.load(Relaxed);
        // Asked by an asker that stays, each is worked out on a thread questions are answered on.
        assert!(over_the_wire(at, explain("select 1 as one")).starts_with("HTTP/1.1 200"));
        assert!(over_the_wire(at, get("/api/v1/tables")).starts_with("HTTP/1.1 200"));
        assert_eq!(run(), 2);
        // With every one of those threads taken, each waits for one;
        let taken = every_thread_taken(&questions, 2);
        let mut askers = Vec::new();
        for request in [explain("select 1 as one"), get("/api/v1/tables")] {
            let mut asker = std::net::TcpStream::connect(at).unwrap();
            asker.write_all(request.replace("connection: close\r\n", "").as_bytes()).unwrap();
            askers.push(asker);
        }
        // and the reader, which still takes requests, has taken these two.
        std::thread::sleep(Duration::from_millis(300));
        assert!(over_the_wire(at, get("/api/v1/version")).starts_with("HTTP/1.1 200"));
        assert_eq!(run(), 2);
        // Their askers go: what was begun for them is let go of with their requests,
        drop(askers);
        std::thread::sleep(Duration::from_millis(500));
        // and when there are threads again it is given none.
        drop(taken);
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(run(), 2, "what was asked by an asker that went was worked out all the same");
        // An asker that stays, asking while the threads are taken, is answered once they are not.
        let taken = every_thread_taken(&questions, 2);
        let mut asker = std::net::TcpStream::connect(at).unwrap();
        asker.write_all(get("/api/v1/tables").as_bytes()).unwrap();
        std::thread::sleep(Duration::from_millis(300));
        assert_eq!(run(), 2);
        drop(taken);
        let mut reply = String::new();
        asker.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        std::io::Read::read_to_string(&mut asker, &mut reply).unwrap();
        assert!(reply.starts_with("HTTP/1.1 200") && run() == 3, "{reply}");
        crate::joined::end(questions, Duration::from_secs(2));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reply_no_part_of_which_is_taken_ends_with_its_questions_time() {
        let limit = Duration::from_millis(400);
        let endpoint = endpoint(Limits { time: Some(limit), ..Limits::default() });
        let asked = || Request::post("/api/v1/sql").header("accept", "application/x-ndjson").body(Full::new(Bytes::from(r#"{"query": "select value from generate_series(1, 1000000000000)"}"#))).unwrap();
        let began = Instant::now();
        let response = handle(endpoint.clone(), asked()).await.unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let mut body = response.into_body();
        // No part is asked for, as none is of an asker that takes nothing. The question has
        // its place until its time is over, and no longer than a tenth of a second after.
        assert_eq!(metric(&endpoint, "siglake_query_questions_under_way"), 1);
        while metric(&endpoint, "siglake_query_questions_under_way") > 0 {
            assert!(began.elapsed() < limit + LATE + Duration::from_millis(700), "under way {:?} after it began", began.elapsed());
            tokio::time::sleep(Duration::from_millis(2)).await;
        }
        assert!(began.elapsed() >= limit, "{:?}", began.elapsed());
        let counted = |endpoint: &Endpoint| ["siglake_query_questions", "siglake_query_questions_failed", "siglake_query_questions_out_of_time"].map(|name| metric(endpoint, name));
        assert_eq!(counted(&endpoint), [1, 1, 1]);
        // An asker that takes the reply after all has the parts made before, whole, and then why it ends.
        let mut reply = String::new();
        while let Some(frame) = body.frame().await {
            reply.push_str(std::str::from_utf8(&frame.unwrap().into_data().unwrap()).unwrap());
        }
        let lines: Vec<Value> = reply.lines().map(|line| serde_json::from_str(line).unwrap_or_else(|err| panic!("{err}: {line}"))).collect();
        let (last, before) = lines.split_last().unwrap();
        assert_eq!(last["kind"], "time", "{last}");
        assert!(last["error"].as_str().unwrap().contains("after 400 ms"), "{last}");
        let rows: Vec<&Value> = before.iter().filter_map(|line| line.get("rows")).flat_map(|rows| rows.as_array().unwrap()).collect();
        assert_eq!(before[0], json!({"columns": ["value"]}));
        assert!(rows.len() > 1000 && rows.iter().zip(1i64..).all(|(row, value)| row["value"] == value), "{} rows before it", rows.len());
        assert_eq!(counted(&endpoint), [1, 1, 1]);
        // One whose reply is let go of untaken, as when its asker goes, is ended then.
        let response = handle(endpoint.clone(), asked()).await.unwrap();
        assert_eq!(metric(&endpoint, "siglake_query_questions_under_way"), 1);
        drop(response);
        settled(&endpoint).await;
        assert_eq!(counted(&endpoint), [2, 2, 1]);
    }

    #[tokio::test]
    async fn what_takes_work_to_say_of_the_reader_is_worked_out_off_the_threads_that_take_requests() {
        // On one thread, which here is every thread that takes requests: work done on it is
        // in the way of the request after.
        let endpoint = endpoint(Limits::default());
        let takes = Duration::from_millis(300);
        *endpoint.diagnosing_takes.lock().unwrap() = takes;
        let began = Instant::now();
        let asked = |path: &'static str| {
            let endpoint = endpoint.clone();
            async move { (sent(&endpoint, Request::get(path), "").await, began.elapsed()) }
        };
        let done = std::sync::atomic::AtomicBool::new(false);
        let three = async {
            let three = tokio::join!(asked("/held"), asked("/heap"), asked("/heap/allocator"));
            done.store(true, Relaxed);
            three
        };
        // Which release it is, asked every 10 ms until the three are worked out: how many
        // times, and the longest it was from one to the next.
        let others = async {
            let (mut asked, mut slowest) = (0, Duration::ZERO);
            while !done.load(Relaxed) {
                let since = Instant::now();
                tokio::time::sleep(Duration::from_millis(10)).await;
                assert_eq!(sent(&endpoint, Request::get("/api/v1/version"), "").await.0, StatusCode::OK);
                (asked, slowest) = (asked + 1, slowest.max(since.elapsed()));
            }
            (asked, slowest)
        };
        let ((held, heap, allocator), (others, slowest)) = tokio::join!(three, others);
        for ((status, said), _) in [&held, &heap, &allocator] {
            assert_eq!(*status, StatusCode::OK, "{said}");
        }
        assert!(serde_json::from_str::<Value>(&held.0.1).unwrap()["tables"].is_object(), "{}", held.0.1);
        assert!(others > 30 && slowest < Duration::from_millis(100), "{others} other requests were answered meanwhile, {slowest:?} at the most from one to the next");
        // One at a time: the last of the three waited for the two before it.
        let last = held.1.max(heap.1).max(allocator.1);
        assert!(last >= takes * 3, "the three were worked out in {last:?}");
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_answer_not_written_out_in_time_is_not_given_and_not_counted_as_given() {
        let limit = Duration::from_millis(300);
        let endpoint = endpoint(Limits { time: Some(limit), ..Limits::default() });
        let counted = |endpoint: &Endpoint| ["siglake_query_questions", "siglake_query_questions_failed", "siglake_query_questions_out_of_time"].map(|name| metric(endpoint, name));
        let question = r#"{"query": "select value from generate_series(1, 3)"}"#;
        // Written out in time: the answer, counted as one.
        let (status, reply) = sent(&endpoint, Request::post("/api/v1/sql"), question).await;
        assert_eq!((status, counted(&endpoint)), (StatusCode::OK, [1, 0, 0]), "{reply}");
        // Its rows read at once and written out when the time is over, before the threads
        // that take requests say so and after: no answer either way, and counted as none
        // once, though the second is written out in the end with nobody to give it to.
        // And one written out in time that is not said to be the reply until its asker has
        // been told that the time is over: it is not counted as given either.
        let late = [(limit + LATE / 2, Duration::ZERO), (limit + LATE * 3, Duration::ZERO), (Duration::ZERO, limit + LATE * 3)];
        for (asked, (before, after)) in (1..).zip(late) {
            let takes = before + after;
            *endpoint.writing_takes.lock().unwrap() = (before, after);
            let began = Instant::now();
            let (status, reply) = sent(&endpoint, Request::post("/api/v1/sql"), question).await;
            assert_eq!(status, StatusCode::GATEWAY_TIMEOUT, "written out after {takes:?}: {reply}");
            assert!(reply.contains(r#""kind":"time""#) && began.elapsed() < limit + LATE * 2, "{reply} after {:?}", began.elapsed());
            settled(&endpoint).await;
            assert!(began.elapsed() >= takes, "{:?}", began.elapsed());
            assert_eq!(counted(&endpoint), [1 + asked, asked, asked], "written out after {takes:?}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn an_answer_whose_rows_were_read_in_time_ends_with_its_last_line_however_late_that_is_taken() {
        let limit = Duration::from_millis(300);
        let endpoint = endpoint(Limits { time: Some(limit), ..Limits::default() });
        let counted = |endpoint: &Endpoint| ["siglake_query_questions", "siglake_query_questions_failed", "siglake_query_questions_out_of_time"].map(|name| metric(endpoint, name));
        for accept in ["application/x-ndjson", "text/csv"] {
            // The columns and one part of rows are as many as wait for an asker: the last of
            // the reply, which for lines says how many rows there were, waits behind them.
            let asked = Request::post("/api/v1/sql").header("accept", accept).header("te", "trailers").body(Full::new(Bytes::from(r#"{"query": "select value from generate_series(1, 5000)"}"#))).unwrap();
            let before = counted(&endpoint);
            let response = handle(endpoint.clone(), asked).await.unwrap();
            assert_eq!(response.status(), StatusCode::OK);
            let mut body = response.into_body();
            // Its rows are read at once, and it is ended then: answered, with no place held while its asker is away.
            settled(&endpoint).await;
            assert_eq!(counted(&endpoint), [before[0] + 1, before[1], before[2]], "{accept}");
            // The asker takes the reply when the time is long over, and has all of it.
            tokio::time::sleep(limit + LATE + Duration::from_millis(200)).await;
            let (mut reply, mut after) = (String::new(), None);
            while let Some(frame) = body.frame().await {
                match frame.unwrap_or_else(|cut| panic!("{accept}: {cut}")).into_data() {
                    Ok(data) => reply.push_str(std::str::from_utf8(&data).unwrap()),
                    Err(frame) => after = frame.into_trailers().ok(),
                }
            }
            match accept {
                "text/csv" => {
                    assert_eq!(reply.lines().count(), 5001, "{accept}");
                    assert_eq!(after.expect("said after it")["siglake-row-count"], "5000");
                }
                _ => {
                    let last: Value = serde_json::from_str(reply.lines().last().unwrap()).unwrap();
                    assert_eq!((&last["row_count"], &last["truncated"]), (&json!(5000), &json!(false)), "{last}");
                }
            }
            assert_eq!(counted(&endpoint), [before[0] + 1, before[1], before[2]], "{accept}");
        }
    }

    /// A name in JSON is text: a map that is keyed by something else is given
    /// in the forms that have it, and refused as the question's in the two of
    /// JSON, before anything of a reply is sent.
    #[tokio::test(flavor = "multi_thread")]
    async fn a_map_that_json_has_no_names_for_is_given_in_the_other_forms() {
        let endpoint = endpoint(Limits::default());
        let body = json!({"query": "select value, map([value], ['a']) as m from generate_series(1, 3)"}).to_string();
        for accept in ["application/json", "application/x-ndjson"] {
            let (status, is, _, reply) = formed(&endpoint, accept, false, &body).await;
            let said: Value = serde_json::from_slice(&reply.unwrap().0).unwrap();
            assert_eq!((status, is.as_str(), &said["kind"]), (StatusCode::BAD_REQUEST, "application/json", &json!("question")), "{accept}: {said}");
            assert!(said["error"].as_str().unwrap().contains("whose keys are Int64"), "{accept}: {said}");
        }
        for accept in [CSV, ARROW, PARQUET] {
            let (status, _, _, reply) = formed(&endpoint, accept, false, &body).await;
            assert!(status == StatusCode::OK && reply.is_ok(), "{accept}");
        }
    }

    /// Times of a zone that nobody knows cannot be written as text, and are the
    /// question's to put right in each form that would.
    #[tokio::test(flavor = "multi_thread")]
    async fn times_of_a_zone_that_is_none_are_the_questions_fault_in_every_form_of_text() {
        let endpoint = endpoint(Limits::default());
        let body = json!({"query": "select from_unixtime(value, 'Europe/Pariss') as t from generate_series(1, 3)"}).to_string();
        for accept in ["application/json", "application/x-ndjson", CSV] {
            let (status, _, _, reply) = formed(&endpoint, accept, false, &body).await;
            let said: Value = serde_json::from_slice(&reply.unwrap().0).unwrap();
            assert_eq!((status, &said["kind"]), (StatusCode::BAD_REQUEST, &json!("question")), "{accept}: {said}");
            assert!(said["error"].as_str().unwrap().contains("Europe/Pariss"), "{accept}: {said}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reading_that_ends_without_a_word_does_not_end_its_reply_as_a_whole_answer_ends() {
        let endpoint = endpoint(Limits { rows: None, ..Limits::default() });
        let counted = |endpoint: &Endpoint| ["siglake_query_questions", "siglake_query_questions_failed"].map(|name| metric(endpoint, name));
        let body = json!({"query": "select value, concat('row ', cast(value as varchar)) as said from generate_series(1, 200000)"}).to_string();
        const LINES: &str = "application/x-ndjson";
        // Read to its end, the answer is whole in each form.
        for accept in [LINES, CSV, ARROW, PARQUET] {
            let (status, _, _, reply) = formed(&endpoint, accept, false, &body).await;
            assert!(status == StatusCode::OK && reply.is_ok(), "{accept}");
        }
        // The reading ends after its second batch of rows without a word, as one that panics does:
        // by then the reply has begun, and what has been sent of it is no whole answer.
        *endpoint.reading_ends_after.lock().unwrap() = Some(2);
        for (accept, trailers) in [(LINES, false), (LINES, true), (CSV, false), (CSV, true), (ARROW, false), (ARROW, true), (PARQUET, false), (PARQUET, true)] {
            settled(&endpoint).await;
            let before = counted(&endpoint);
            let (status, _, _, reply) = formed(&endpoint, accept, trailers, &body).await;
            assert_eq!(status, StatusCode::OK, "{accept}");
            match accept {
                // Lines of JSON have a place for it: the last line says so, and no line counts the rows.
                LINES => {
                    let (bytes, after) = reply.expect("lines end as a body ends");
                    let text = String::from_utf8(bytes.to_vec()).unwrap();
                    let last: Value = serde_json::from_str(text.lines().last().unwrap()).unwrap();
                    assert_eq!(last["kind"], "failed", "{last}");
                    assert!(text.lines().count() > 1 && !text.contains("row_count") && after.is_none(), "{last}");
                }
                // The others have none: the reply is cut, which an asker's client sees as a transfer that failed.
                _ => assert!(reply.is_err(), "{accept} {trailers}: the reply ended as a whole answer's does"),
            }
            // It is a question that ended, and failed.
            settled(&endpoint).await;
            assert_eq!(counted(&endpoint), [before[0] + 1, before[1] + 1], "{accept}");
        }
        *endpoint.reading_ends_after.lock().unwrap() = None;
        let (status, _, _, reply) = formed(&endpoint, CSV, false, &body).await;
        assert!(status == StatusCode::OK && reply.is_ok());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 3)]
    async fn a_reply_whose_reading_ends_as_its_time_is_said_to_be_over_is_told_so_all_the_same() {
        // A reading that lets go of the reply the moment it finds the end said, as one does
        // that read its last row just then: many times over, for the moment to be met.
        for form in [Form::Lines, Form::Csv] {
            for _ in 0..200 {
                let (parts, mut taken) = tokio::sync::mpsc::channel::<Part>(2);
                let (said_so, limit) = (Arc::new(AtomicBool::new(false)), Duration::from_millis(1));
                let watch = Watch {
                    due: (tokio::time::Instant::now() + limit, limit),
                    said_so: said_so.clone(),
                    served: Arc::new(Served::default()),
                    form,
                    parts: parts.downgrade(),
                    kept: Arc::default(),
                    reading: Ending { task: tokio::spawn(std::future::pending::<()>()).abort_handle(), question: Arc::default(), left: None },
                    closing: None,
                    taken: Duration::from_secs(5),
                    timed: Arc::default(),
                    known: Known::of(&super::tests::endpoint(Limits::default())),
                };
                let reading = std::thread::spawn(move || {
                    while !said_so.load(Relaxed) {
                        std::hint::spin_loop();
                    }
                    drop(parts);
                });
                let watch = tokio::spawn(watched(watch));
                match (taken.recv().await, form.says_what_went_wrong()) {
                    (Some((Ok(said), true)), true) => assert!(std::str::from_utf8(said.data_ref().unwrap()).unwrap().contains(r#""kind":"time""#)),
                    (Some((Err(Cut), true)), false) => {}
                    (other, _) => panic!("{form:?}: the reply ended with {:?}", other.map(|(part, last)| (part.is_ok(), last))),
                }
                assert!(taken.recv().await.is_none());
                watch.abort();
                reading.join().unwrap();
            }
        }
    }

    #[test]
    fn an_asker_that_takes_nothing_of_an_answer_is_let_go_of_when_the_time_is_over() {
        use std::io::{Read, Write};
        let (limit, taken) = (Duration::from_millis(1000), Duration::from_millis(500));
        let (at, questions) = served_on(2, Limits { at_once: Some(1), time: Some(limit), taken, ..Limits::default() });
        let forms = ["application/x-ndjson", "text/csv", "application/vnd.apache.arrow.stream", "application/vnd.apache.parquet"];
        for (asked, accept) in forms.into_iter().enumerate() {
            // An answer of many times what a connection holds unread, asked for and not read.
            let mut asker = std::net::TcpStream::connect(at).unwrap();
            asker.write_all(post(accept, r#"{"query": "select value, value * 3 as thrice from generate_series(1, 1000000000000)"}"#).replace("connection: close\r\n", "").as_bytes()).unwrap();
            let began = Instant::now();
            while !under_way(at, 1) {
                assert!(began.elapsed() < Duration::from_millis(500), "{accept}: the question was not taken");
                std::thread::sleep(Duration::from_millis(5));
            }
            // It has the one place there is, and another asker is told to come back,
            let other = over_the_wire(at, post("application/json", r#"{"query": "select 8 as eight"}"#));
            assert!(began.elapsed() > limit || (other.starts_with("HTTP/1.1 503") && other.contains(r#""kind":"busy""#)), "{accept}: {other}");
            // until its time is over, and no longer than a tenth of a second after.
            while !under_way(at, 0) {
                assert!(began.elapsed() < limit + LATE + Duration::from_millis(700), "{accept}: under way {:?} after it began, with its asker taking nothing", began.elapsed());
                std::thread::sleep(Duration::from_millis(5));
            }
            assert!(began.elapsed() >= limit, "{accept}: {:?}", began.elapsed());
            // Another asker is answered then,
            let other = over_the_wire(at, post("application/json", r#"{"query": "select 8 as eight"}"#));
            assert!(other.starts_with("HTTP/1.1 200") && other.contains(r#""eight":8"#), "{accept}: {other}");
            let metrics = over_the_wire(at, get("/metrics"));
            assert!(metrics.contains(&format!("siglake_query_questions_out_of_time {}\n", asked + 1)), "{accept}: {metrics}");
            // and the connection is closed by the reader once what was left has waited as long
            // as it may: the asker that reads at last finds a reply that is not whole, and its end.
            std::thread::sleep((limit + LATE + taken + Duration::from_millis(300)).saturating_sub(began.elapsed()));
            asker.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
            let (mut reply, reading) = (Vec::new(), Instant::now());
            let read = asker.read_to_end(&mut reply);
            assert!(reading.elapsed() < Duration::from_secs(5), "{accept}: the connection was not closed: {read:?} after {:?}", reading.elapsed());
            assert!(reply.starts_with(b"HTTP/1.1 200") && !reply.ends_with(b"0\r\n\r\n"), "{accept}: a reply of {} bytes that ends as a whole one does", reply.len());
        }
        // Each was a question that ended out of time, and each of the others one that was answered.
        let metrics = over_the_wire(at, get("/metrics"));
        let asked = forms.len();
        assert!(metrics.contains(&format!("siglake_query_questions_failed {asked}\n")) && metrics.contains(&format!("siglake_query_questions {}\n", asked * 2)), "{metrics}");
        crate::joined::end(questions, Duration::from_secs(2));
    }

    #[test]
    fn over_http2_an_asker_that_takes_nothing_keeps_the_connection_while_it_carries_anything_else() {
        let (limit, taken) = (Duration::from_millis(1000), Duration::from_millis(400));
        let (at, questions) = served_on(2, Limits { at_once: Some(2), time: Some(limit), taken, ..Limits::default() });
        let asker = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        asker.block_on(async {
            let stream = tokio::net::TcpStream::connect(at).await.unwrap();
            let (mut ask, connection) = hyper::client::conn::http2::Builder::new(TokioExecutor::new()).initial_stream_window_size(65_535).handshake(TokioIo::new(stream)).await.unwrap();
            let mut connection = tokio::spawn(connection);
            let post = |accept: &str, sql: &str| Request::post(format!("http://{at}/api/v1/sql")).header("accept", accept).body(Full::new(Bytes::from(json!({"query": sql}).to_string()))).unwrap();
            let long = "select value, value * 3 as thrice from generate_series(1, 1000000000000)";
            // An answer of many times what a stream holds unread, asked for and not read.
            let began = Instant::now();
            let unread = ask.send_request(post("text/csv", long)).await.unwrap();
            assert_eq!((unread.status(), unread.version()), (StatusCode::OK, hyper::Version::HTTP_2));
            // The same on the same connection, asked later and taken as it comes: its time is over later.
            tokio::time::sleep(Duration::from_millis(800).saturating_sub(began.elapsed())).await;
            let mut read = ask.send_request(post("text/csv", long)).await.unwrap().into_body();
            let reading = tokio::spawn(async move {
                let mut bytes = 0usize;
                loop {
                    match read.frame().await {
                        Some(Ok(part)) => bytes += part.data_ref().map_or(0, |data| data.len()),
                        Some(Err(_)) => return (bytes, false),
                        None => return (bytes, true),
                    }
                }
            });
            // The first one's time is over, and it has waited as long again as what is left of a reply may. The
            // connection carries the second, and is kept: a third question on it is answered.
            tokio::time::sleep((limit + LATE + taken + Duration::from_millis(150)).saturating_sub(began.elapsed())).await;
            assert!(!connection.is_finished(), "the connection was closed under what else is asked on it");
            let other = ask.send_request(post("application/json", "select 8 as eight")).await.expect("the connection is there");
            assert_eq!(other.status(), StatusCode::OK);
            let reply = other.into_body().collect().await.unwrap().to_bytes();
            assert!(String::from_utf8_lossy(&reply).contains(r#""eight":8"#), "{reply:?}");
            // The second ends short when its own time is over, and was taken to there. Now the connection
            // carries nothing but a reply that is overdue and untaken, and is closed as one of HTTP/1 is.
            let (bytes, whole) = reading.await.unwrap();
            assert!(bytes > 0 && !whole, "{bytes} bytes of a reply that ended as a whole answer's does: {whole}");
            let closed = tokio::time::timeout(Duration::from_secs(3), &mut connection).await;
            assert!(closed.is_ok(), "the connection was kept for a reply overdue and untaken, with nothing else on it");
            // What was left unread ends short, and not as a whole answer's does.
            assert!(unread.into_body().collect().await.is_err(), "the reply ended as a whole answer's does");
        });
        let metrics = over_the_wire(at, get("/metrics"));
        assert!(metrics.contains("siglake_query_questions_out_of_time 2\n") && metrics.contains("siglake_query_questions 3\n") && metrics.contains("siglake_query_questions_failed 2\n"), "{metrics}");
        crate::joined::end(questions, Duration::from_secs(2));
    }

    #[test]
    fn a_connection_is_closed_for_untaken_replies_when_it_carries_nothing_else_or_too_many_of_them() {
        let closed = |in_flight, untaken| Carries { in_flight, untaken }.closed_for_the_untaken();
        // Not for what is taken, however much of it, and not one that carries nothing.
        assert!(!closed(0, 0) && !closed(1, 0) && !closed(100, 0));
        // Its one request, as a connection of HTTP/1 has, and every one of several.
        assert!(closed(1, 1) && closed(3, 3));
        // Kept for what else it carries,
        assert!(!closed(2, 1) && !closed(100, MOST_UNTAKEN));
        // but not with more untaken than a connection may have.
        assert!(closed(100, MOST_UNTAKEN + 1));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn a_reply_overdue_and_untaken_is_let_go_of_and_counted_on_a_connection_that_carries_others() {
        let closing = Closing::default();
        let told = |closing: &Closing| {
            let closing = closing.clone();
            async move { tokio::time::timeout(Duration::from_millis(50), closing.0.close.notified()).await.is_ok() }
        };
        let (one, other) = (closing.request(), closing.request());
        // Two parts made and not taken, and a reading that waits to put a third: its question ended in time.
        let (parts, taken) = tokio::sync::mpsc::channel::<Part>(2);
        for _ in 0..2 {
            parts.send((Ok(Frame::data(Bytes::from_static(b"a part"))), false)).await.unwrap();
        }
        let held = Arc::new(Mutex::new(Kept { taken: Some(taken), ..Kept::default() }));
        let waiting = parts.clone();
        let reading = tokio::spawn(async move { waiting.send((Ok(Frame::data(Bytes::from_static(b"a third"))), false)).await.is_ok() });
        let limit = Duration::from_millis(20);
        let said_so = Arc::new(AtomicBool::new(true));
        let watch = Watch {
            due: (tokio::time::Instant::now() + limit, limit),
            said_so: said_so.clone(),
            served: Arc::new(Served::default()),
            form: Form::Csv,
            parts: parts.downgrade(),
            kept: held.clone(),
            reading: Ending { task: reading.abort_handle(), question: Arc::default(), left: None },
            closing: Some((closing.clone(), true)),
            taken: Duration::from_millis(40),
            timed: Arc::default(),
            known: Known::of(&super::tests::endpoint(Limits::default())),
        };
        tokio::spawn(watched(watch)).await.unwrap();
        // Let go of: the parts, and the reading with the one it waited to put. Nothing more can be put.
        assert!(kept(&held).taken.is_none() && parts.is_closed());
        assert!(reading.await.is_err_and(|ended| ended.is_cancelled()));
        // Counted on its connection, which carries another request and is kept for it,
        assert_eq!(*closing.0.carries.lock().unwrap(), Carries { in_flight: 2, untaken: 1 });
        assert!(!told(&closing).await);
        // and is closed when it carries nothing else.
        drop(other);
        assert!(told(&closing).await);
        // Taken up after all, the reply ends short; and let go of, it is counted no longer.
        let end = End { form: Form::Csv, whole: Arc::default(), timed: Arc::default(), limit: Some(limit), said_so, served: Arc::new(Served::default()) };
        let mut reply = Parts { kept: held, on: Some(closing.clone()), _work: Work::on(None, async {}), watch: None, _there: None, ended: false, end, let_go: None };
        assert!(matches!(futures::StreamExt::next(&mut reply).await, Some(Err(Cut))));
        assert!(futures::StreamExt::next(&mut reply).await.is_none());
        drop(reply);
        assert_eq!(*closing.0.carries.lock().unwrap(), Carries { in_flight: 1, untaken: 0 });
        drop(one);
        assert_eq!(*closing.0.carries.lock().unwrap(), Carries::default());
        assert!(!told(&closing).await);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_fault_in_a_requests_own_work_is_told_in_the_readers_words() {
        let endpoint = endpoint(Limits::default());
        let question = r#"{"query": "select 7 as seven"}"#;
        endpoint.engine.faults.store(true, Relaxed);
        // The tables there are, a plan, and an answer given whole: each is work of a task of its own.
        let asked = [
            ("/api/v1/tables", sent(&endpoint, Request::get("/api/v1/tables"), "").await),
            ("/api/v1/explain", sent(&endpoint, Request::post("/api/v1/explain"), question).await),
            ("/api/v1/sql", sent(&endpoint, Request::post("/api/v1/sql"), question).await),
        ];
        for (path, (status, reply)) in asked {
            let said: Value = serde_json::from_str(&reply).unwrap_or_else(|_| panic!("{path}: {reply}"));
            assert_eq!((status, said["kind"].as_str(), said["error"].as_str()), (StatusCode::INTERNAL_SERVER_ERROR, Some("failed"), Some(crate::TASK_ENDED)), "{path}: {reply}");
            assert!(!reply.contains("made for a test") && !reply.contains("/the/readers"), "{path}: {reply}");
        }
        // And the reader answers on.
        endpoint.engine.faults.store(false, Relaxed);
        assert_eq!(sent(&endpoint, Request::post("/api/v1/sql"), question).await.0, StatusCode::OK);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_plan_is_of_a_question_that_reads_rows_and_of_nothing_else() {
        let endpoint = endpoint(Limits::default());
        let asked = |path: &'static str, sql: &'static str| {
            let endpoint = endpoint.clone();
            async move { sent(&endpoint, Request::post(path), &json!({"query": sql}).to_string()).await }
        };
        let refused = |path: &'static str, sql: &'static str, (status, reply): (StatusCode, String)| {
            let said: Value = serde_json::from_str(&reply).unwrap_or_else(|_| panic!("{path} {sql}: {reply}"));
            assert_eq!((status, said["kind"].as_str()), (StatusCode::BAD_REQUEST, Some("question")), "{path} {sql}: {reply}");
        };
        // Asked for with EXPLAIN: of a question, and not of what shows, describes, explains or changes.
        for sql in ["explain select 7 as seven", "explain with s as (select 7 as seven) select seven from s", "explain values (1), (2)"] {
            assert_eq!(asked("/api/v1/sql", sql).await.0, StatusCode::OK, "{sql}");
        }
        for sql in ["explain show tables", "explain describe select 7 as seven", "explain explain select 7 as seven", "explain create table made as select 1", "explain set datafusion.execution.batch_size = 1"] {
            refused("/api/v1/sql", sql, asked("/api/v1/sql", sql).await);
        }
        // Sent to the path of plans, the same of each.
        for sql in ["select 7 as seven", "explain select 7 as seven", "describe select 7 as seven"] {
            assert_eq!(asked("/api/v1/explain", sql).await.0, StatusCode::OK, "{sql}");
        }
        for sql in ["show tables", "explain show tables", "explain describe select 7 as seven", "explain explain select 7 as seven", "create table made as select 1"] {
            refused("/api/v1/explain", sql, asked("/api/v1/explain", sql).await);
        }
        // What describes is still answered when it is asked itself.
        assert_eq!(asked("/api/v1/sql", "describe select 7 as seven").await.0, StatusCode::OK);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_request_of_http_1_0_is_not_answered_in_a_form_that_cannot_say_it_was_cut() {
        let endpoint = endpoint(Limits::default());
        let asked = |version: hyper::Version, path: &'static str, accept: &'static str| {
            let endpoint = endpoint.clone();
            async move {
                // An answer as an Arrow stream or a Parquet file is no text.
                let request = Request::post(path).version(version).header("accept", accept).body(Full::new(Bytes::from(r#"{"query": "select 7 as seven"}"#))).unwrap();
                let response = handle(endpoint, request).await.unwrap();
                let status = response.status();
                let body = response.into_body().collect().await.map(|body| body.to_bytes()).unwrap_or_default();
                (status, String::from_utf8_lossy(&body).into_owned())
            }
        };
        // CSV and an Arrow stream end only where a connection of HTTP/1.0 does: refused, and told what to ask.
        for accept in [CSV, ARROW] {
            let (status, reply) = asked(hyper::Version::HTTP_10, "/api/v1/sql", accept).await;
            let said: Value = serde_json::from_str(&reply).unwrap_or_else(|_| panic!("{accept}: {reply}"));
            assert_eq!((status, said["kind"].as_str()), (StatusCode::BAD_REQUEST, Some("request")), "{accept}: {reply}");
            assert!(["HTTP/1.1", "application/x-ndjson", "application/vnd.apache.parquet", "application/json"].iter().all(|word| reply.contains(word)), "{accept}: {reply}");
            // Over HTTP/1.1 and HTTP/2 they are answered, as they were.
            for version in [hyper::Version::HTTP_11, hyper::Version::HTTP_2] {
                assert_eq!(asked(version, "/api/v1/sql", accept).await.0, StatusCode::OK, "{accept} over {version:?}");
            }
            // A plan is sent whole in whatever form was asked for.
            assert_eq!(asked(hyper::Version::HTTP_10, "/api/v1/explain", accept).await.0, StatusCode::OK, "{accept}");
        }
        // The forms that say their own end, and the answer sent whole, are for HTTP/1.0 as well.
        for accept in ["application/x-ndjson", PARQUET, "application/json"] {
            assert_eq!(asked(hyper::Version::HTTP_10, "/api/v1/sql", accept).await.0, StatusCode::OK, "{accept}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn what_a_reader_with_tokens_says_of_itself_is_for_a_token_for_every_workspace() {
        let path = std::env::temp_dir().join(format!("siglake-query-of-itself-{}.json", std::process::id()));
        std::fs::write(
            &path,
            r#"{"tokens": [
                {"name": "operators", "token": "all of it", "send": ["*"], "ask": ["*"]},
                {"name": "dashboards", "token": "ask-acme", "ask": ["acme"]},
                {"name": "collector", "token": "send-all", "send": ["*"]}
            ]}"#,
        )
        .unwrap();
        let engine = || Arc::new(Engine::with_catalog(&[], &crate::Options::default(), None).unwrap());
        let closed = Endpoint::new(engine(), Some(Arc::new(Tokens::open(&path).unwrap())), true, Limits::default());
        let open = Endpoint::new(engine(), None, true, Limits::default());
        let got = |endpoint: &Arc<Endpoint>, token: Option<&'static str>, path: &'static str| {
            let (endpoint, request) = (endpoint.clone(), Request::get(path));
            let request = match token {
                Some(token) => request.header("authorization", format!("Bearer {token}")),
                None => request,
            };
            async move { sent(&endpoint, request, "").await }
        };
        for path in OF_ITSELF {
            // With no tokens, anyone; with them, the operators' and no other.
            assert_eq!(got(&open, None, path).await.0, StatusCode::OK, "{path}");
            assert_eq!(got(&closed, Some("all of it"), path).await.0, StatusCode::OK, "{path}");
            for (token, status) in [(None, StatusCode::UNAUTHORIZED), (Some("nobodys"), StatusCode::UNAUTHORIZED), (Some("ask-acme"), StatusCode::FORBIDDEN), (Some("send-all"), StatusCode::FORBIDDEN)] {
                let (said, reply) = got(&closed, token, path).await;
                assert_eq!(said, status, "{path} with {token:?}: {reply}");
                assert!(reply.contains(r#""kind":"token""#) && !reply.contains("tables"), "{path} with {token:?}: {reply}");
            }
            // Only as they are asked for: not whatever is sent to the path.
            assert_eq!(sent(&closed, Request::post(path), "").await.0, StatusCode::NOT_FOUND, "{path}");
        }
        // What Kubernetes and Prometheus read, and which release it is, are open either way.
        for path in ["/readyz", "/healthz", "/metrics", "/api/v1/version"] {
            for endpoint in [&open, &closed] {
                assert_eq!(got(endpoint, None, path).await.0, StatusCode::OK, "{path}");
            }
            assert_eq!(got(&closed, Some("ask-acme"), path).await.0, StatusCode::OK, "{path}");
        }
        std::fs::remove_file(&path).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn metrics_name_tables_to_a_token_for_every_workspace_when_there_are_tokens() {
        use crate::kept::tests::{made, scratch};
        let dir = scratch("metrics");
        let path = std::env::temp_dir().join(format!("siglake-query-metrics-{}.json", std::process::id()));
        std::fs::write(
            &path,
            r#"{"tokens": [
                {"name": "operators", "token": "all of it", "send": ["*"], "ask": ["*"]},
                {"name": "dashboards", "token": "ask-acme", "ask": ["acme"]}
            ]}"#,
        )
        .unwrap();
        let logs = made(None, &dir, "plain.logs", siglake::batch::Shape::Otel).await;
        let engine = Arc::new(Engine::with_catalog(&[("logs".to_string(), logs)], &crate::Options::default(), None).unwrap());
        engine.read_tables().await.unwrap();
        let closed = Endpoint::new(engine.clone(), Some(Arc::new(Tokens::open(&path).unwrap())), true, Limits::default());
        let open = Endpoint::new(engine, None, true, Limits::default());
        let got = |endpoint: &Arc<Endpoint>, token: Option<&'static str>| {
            let (endpoint, request) = (endpoint.clone(), Request::get("/metrics"));
            let request = match token {
                Some(token) => request.header("authorization", format!("Bearer {token}")),
                None => request,
            };
            async move { sent(&endpoint, request, "").await }
        };
        let names_tables = |text: &str| NAMES_TABLES.iter().filter(|name| text.contains(&format!("{name}{{table=\"logs\"}} "))).count();
        let left_out = |text: &str| text.lines().filter(|line| line.starts_with('#') && line.contains("left out")).count();
        // Without tokens, and to the operators' token, every line.
        for (endpoint, token) in [(&open, None), (&open, Some("anything")), (&closed, Some("all of it"))] {
            let (status, text) = got(endpoint, token).await;
            assert_eq!((status, names_tables(&text), left_out(&text)), (StatusCode::OK, 3, 0), "{token:?}: {text}");
        }
        // With tokens, to anyone else: answered as before, without a line that names a table, and told so.
        for token in [None, Some("ask-acme"), Some("nobodys")] {
            let (status, text) = got(&closed, token).await;
            assert_eq!((status, names_tables(&text), left_out(&text)), (StatusCode::OK, 0, 1), "{token:?}: {text}");
            assert!(!text.contains("logs") && text.contains("siglake_query_questions_under_way 0\n") && text.contains("siglake_query_tables_read 1\n"), "{token:?}: {text}");
            // Every line that is no comment is still a name and a number.
            for line in text.lines().filter(|line| !line.starts_with('#')) {
                assert!(line.rsplit_once(' ').is_some_and(|(_, number)| number.parse::<f64>().is_ok()), "{line}");
            }
        }
        std::fs::remove_file(&path).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_token_that_may_only_send_is_refused_every_question() {
        let path = std::env::temp_dir().join(format!("siglake-query-asking-{}.json", std::process::id()));
        std::fs::write(
            &path,
            r#"{"tokens": [
                {"name": "dashboards", "token": "ask-acme", "ask": ["acme"]},
                {"name": "collector", "token": "send-acme", "send": ["*"]}
            ]}"#,
        )
        .unwrap();
        let engine = Arc::new(Engine::with_catalog(&[], &crate::Options::default(), None).unwrap());
        let closed = Endpoint::new(engine, Some(Arc::new(Tokens::open(&path).unwrap())), true, Limits::default());
        let asked = |token: &'static str, path: &'static str| Request::post(path).header("authorization", format!("Bearer {token}"));
        // A question that names no table is of no workspace: asked with a token that may ask of any.
        let (status, reply) = sent(&closed, asked("ask-acme", "/api/v1/sql"), r#"{"query": "select 1 as one"}"#).await;
        assert_eq!(status, StatusCode::OK, "{reply}");
        assert_eq!(sent(&closed, asked("ask-acme", "/api/v1/explain"), r#"{"query": "select 1 as one"}"#).await.0, StatusCode::OK);
        for path in ["/api/v1/sql", "/api/v1/explain", "/api/v1/attributes", "/api/v1/attributes/values"] {
            // Refused before the body is read: one that is no question is not said to be none.
            for body in [r#"{"query": "select 1 as one"}"#, r#"{"query": "select count(*) from acme.logs"}"#, "not a question"] {
                let (status, reply) = sent(&closed, asked("send-acme", path), body).await;
                assert_eq!(status, StatusCode::FORBIDDEN, "{path} {body}: {reply}");
                assert!(reply.contains(r#""kind":"token""#) && reply.contains("no workspace"), "{reply}");
            }
        }
        assert_eq!(sent(&closed, Request::post("/api/v1/sql"), r#"{"query": "select 1 as one"}"#).await.0, StatusCode::UNAUTHORIZED);
        assert_eq!(sent(&closed, asked("nobodys", "/api/v1/sql"), r#"{"query": "select 1 as one"}"#).await.0, StatusCode::UNAUTHORIZED);
        std::fs::remove_file(&path).unwrap();
    }

    /// Ask `query` with `token`, of `path` and in the form `accept` asks for.
    async fn asked_with(endpoint: &Arc<Endpoint>, token: &str, path: &str, accept: Option<&str>, query: &str) -> (StatusCode, String) {
        let request = Request::post(path).header("authorization", format!("Bearer {token}"));
        let request = match accept {
            Some(accept) => request.header("accept", accept),
            None => request,
        };
        sent(endpoint, request, &json!({"query": query}).to_string()).await
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_token_is_held_to_its_workspaces_by_a_questions_words_and_by_its_plan() {
        use crate::kept::tests::{made, scratch, READS_THE_DEFAULT_WORKSPACE};
        let dir = scratch("tokens");
        let catalog = siglake::catalog::Catalog::memory();
        made(Some(&catalog), &dir, "acme.logs", siglake::batch::Shape::Otel).await;
        // The workspace `public` has a table named as the reader's own is, of other columns: spans.
        made(Some(&catalog), &dir, "public.logs", siglake::batch::Shape::Traces).await;
        let logs = made(None, &dir, "plain.logs", siglake::batch::Shape::Otel).await;
        let range = made(None, &dir, "plain.range", siglake::batch::Shape::Otel).await;
        let engine = Arc::new(Engine::with_catalog(&[("logs".to_string(), logs), ("range".to_string(), range)], &crate::Options::default(), Some(catalog)).unwrap());
        let path = std::env::temp_dir().join(format!("siglake-query-held-to-{}.json", std::process::id()));
        std::fs::write(
            &path,
            r#"{"tokens": [
                {"name": "dashboards", "token": "ask-acme", "ask": ["acme"]},
                {"name": "a workspace named as DataFusion names its own schema", "token": "ask-public", "ask": ["public"]},
                {"name": "operators", "token": "all of it", "send": ["*"], "ask": ["*"]}
            ]}"#,
        )
        .unwrap();
        let closed = Endpoint::new(engine, Some(Arc::new(Tokens::open(&path).unwrap())), true, Limits::default());
        // Every way a question is asked, and its plan.
        let ways = [("/api/v1/sql", None), ("/api/v1/sql", Some("application/x-ndjson")), ("/api/v1/sql", Some("text/csv")), ("/api/v1/explain", None)];
        let refused = |status: StatusCode, reply: &str| status == StatusCode::FORBIDDEN && reply.contains(r#""kind":"token""#) && reply.contains(crate::NOT_FOR);

        // A question that reads a table of the default workspace, written so that the name is
        // also called for rows: the operators' token is answered, and a token for `acme` is not.
        // Here both checks refuse it, the words' and the plan's, and either would alone: each
        // is shown by itself further down, with the other taken away.
        for sql in READS_THE_DEFAULT_WORKSPACE {
            let (status, reply) = asked_with(&closed, "all of it", "/api/v1/sql", None, sql).await;
            assert_eq!(status, StatusCode::OK, "{sql}: {reply}");
            for (path, accept) in ways {
                let (status, reply) = asked_with(&closed, "ask-acme", path, accept, sql).await;
                assert!(refused(status, &reply), "{path} {accept:?} {sql}: {status} {reply}");
                let (status, reply) = asked_with(&closed, "ask-acme", path, accept, &format!("explain {sql}")).await;
                assert!(refused(status, &reply), "{path} {accept:?} explain {sql}: {status} {reply}");
            }
            let (status, reply) = asked_with(&closed, "ask-acme", "/api/v1/sql", None, &format!("describe {sql}")).await;
            assert!(refused(status, &reply), "describe {sql}: {status} {reply}");
        }

        // What reads of its own workspace or of no table is answered: a name the question
        // gives itself though a table has it, rows a function makes though a table has its
        // name, and the plan of such rows asked for as a question.
        let its_own = [
            "select count(*) from acme.logs",
            "with logs as (select 1 as one) select * from logs",
            "with range as (select 1 as one) select * from range",
            "select count(*) from generate_series(1, 3)",
            "select count(*) from range(1) a, range(2) b",
            "explain select * from generate_series(1, 2)",
            "explain analyze select count(*) from range(1, 5)",
            "describe acme.logs",
            "describe select * from range(1)",
        ];
        for sql in its_own {
            for (path, accept) in ways {
                let (status, reply) = asked_with(&closed, "ask-acme", path, accept, sql).await;
                assert_eq!(status, StatusCode::OK, "{path} {accept:?} {sql}: {reply}");
            }
        }

        // A workspace named `public`, which is DataFusion's own name for a schema: its token
        // is answered its own table by that name, and nothing of the reader's own tables,
        // which 1.0.0 gave it under that name.
        for sql in ["select count(*) from public.logs", "select count(*) from datafusion.public.logs", "describe public.logs"] {
            for token in ["ask-public", "all of it"] {
                let (status, reply) = asked_with(&closed, token, "/api/v1/sql", None, sql).await;
                assert_eq!(status, StatusCode::OK, "{token} {sql}: {reply}");
            }
            let (status, reply) = asked_with(&closed, "ask-acme", "/api/v1/sql", None, sql).await;
            assert!(refused(status, &reply), "{sql}: {status} {reply}");
        }
        for sql in ["select count(*) from logs", "select count(*) from default.logs", "select (select count(*) from default.range) as n", "describe default.logs"] {
            for (path, accept) in ways {
                let (status, reply) = asked_with(&closed, "ask-public", path, accept, sql).await;
                assert!(refused(status, &reply), "{path} {accept:?} {sql}: {status} {reply}");
            }
        }
        // What that token is told of a column that is not there is of its own table's columns, as
        // a token for any workspace is told of its own: 1.0.0 told it the default workspace's.
        for (path, accept) in ways {
            let (status, reply) = asked_with(&closed, "ask-public", path, accept, "select zzzzzzzzzzzz from public.logs").await;
            assert!(status == StatusCode::BAD_REQUEST && reply.contains(r#""kind":"question""#) && reply.contains("zzzzzzzzzzzz"), "{path} {accept:?}: {status} {reply}");
            assert!(!reply.contains("severity_text") && !reply.contains("default"), "{path} {accept:?}: {reply}");
            let (theirs, said) = asked_with(&closed, "ask-acme", path, accept, "select zzzzzzzzzzzz from acme.logs").await;
            assert!(theirs == status && said.contains(r#""kind":"question""#) && said.contains("severity_text"), "{path} {accept:?}: {theirs} {said}");
            // And of a table that is not there, that its workspace has none of the name: whether the
            // default workspace has one, which the reader's own `range` is, is not to be learnt so.
            for table in ["nothere", "range"] {
                let sql = format!("select count(*) from public.{table}");
                let (status, reply) = asked_with(&closed, "ask-public", path, accept, &sql).await;
                assert!(status == StatusCode::NOT_FOUND && reply.contains(r#""kind":"table""#), "{path} {accept:?} {sql}: {status} {reply}");
                let (status, reply) = asked_with(&closed, "ask-acme", path, accept, &sql.replace("public", "acme")).await;
                assert!(status == StatusCode::NOT_FOUND && reply.contains(r#""kind":"table""#), "{path} {accept:?} {sql} of acme: {status} {reply}");
                // A token for another workspace is told nothing of either.
                let (status, reply) = asked_with(&closed, "ask-acme", path, accept, &sql).await;
                assert!(refused(status, &reply), "{path} {accept:?} {sql}: {status} {reply}");
            }
        }

        // The plan alone, with the words taken to name nothing: the plan reads a table of
        // the default workspace, and a token for another is refused by that.
        settled(&closed).await;
        let counted = |endpoint: &Endpoint| ["siglake_query_questions_refused", "siglake_query_questions", "siglake_query_questions_failed"].map(|name| metric(endpoint, name));
        let before = counted(&closed);
        let by_its_plan = [
            "select count(*) from logs",
            "select count(*) from datafusion.default.logs",
            "select 1 where exists (select 1 from default.logs)",
            "select (select count(*) from range) as n",
            "describe default.logs",
            "describe select * from logs",
            "explain select count(*) from logs",
        ];
        closed.engine.words_unread.store(true, Relaxed);
        for sql in by_its_plan {
            assert!(closed.engine.workspaces_asked(sql).unwrap().is_empty(), "{sql}");
            for (path, accept) in ways {
                let (status, reply) = asked_with(&closed, "ask-acme", path, accept, sql).await;
                assert!(refused(status, &reply), "{path} {accept:?} {sql}: {status} {reply}");
            }
            let (status, reply) = asked_with(&closed, "all of it", "/api/v1/sql", None, sql).await;
            assert_eq!(status, StatusCode::OK, "{sql}: {reply}");
        }
        closed.engine.words_unread.store(false, Relaxed);
        // Each was refused, and counted as that: not as a question that ended, nor as one that failed.
        settled(&closed).await;
        let (after, asked) = (counted(&closed), (by_its_plan.len() * ways.len()) as u64);
        assert_eq!(after, [before[0] + asked, before[1] + by_its_plan.len() as u64, before[2]]);

        // The words alone, with every plan taken to read what its asker may: the questions
        // that name the default workspace's table in their words are refused by that.
        closed.engine.plan_unread.store(true, Relaxed);
        for sql in READS_THE_DEFAULT_WORKSPACE {
            assert_eq!(closed.engine.workspaces_asked(sql).unwrap(), ["default"], "{sql}");
            for (path, accept) in ways {
                let (status, reply) = asked_with(&closed, "ask-acme", path, accept, sql).await;
                assert!(refused(status, &reply), "{path} {accept:?} {sql}: {status} {reply}");
            }
        }
        // With neither, nothing holds the token to its workspace: which is what each of the
        // two parts stands against, and why neither passes for the other's sake.
        closed.engine.words_unread.store(true, Relaxed);
        for sql in ["select count(*) from logs", "select count(*) from default.logs"] {
            let (status, reply) = asked_with(&closed, "ask-acme", "/api/v1/sql", None, sql).await;
            assert_eq!(status, StatusCode::OK, "{sql}: {reply}");
        }
        closed.engine.words_unread.store(false, Relaxed);
        closed.engine.plan_unread.store(false, Relaxed);
        std::fs::remove_file(&path).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_table_that_is_not_there_is_told_by_a_kind_of_its_own() {
        let endpoint = endpoint(Limits::default());
        for query in ["select count(*) from nowhere", "select a.value from generate_series(1, 3) a join nowhere b on a.value = b.value"] {
            let body = format!(r#"{{"query": "{query}"}}"#);
            let (status, reply) = whole(&endpoint, &body).await;
            assert_eq!((status, reply["kind"].as_str()), (StatusCode::NOT_FOUND, Some("table")), "{query}: {reply}");
            assert!(reply["error"].as_str().unwrap().contains("nowhere"), "{reply}");
            // As a status, in every form: nothing of an answer has been sent.
            let (status, said) = sent(&endpoint, Request::post("/api/v1/sql").header("accept", "application/x-ndjson"), &body).await;
            assert!(status == StatusCode::NOT_FOUND && said.contains(r#""kind":"table""#), "{query}: {said}");
        }
        // So is its plan, and what its columns are.
        for (path, query) in [("/api/v1/explain", "select count(*) from nowhere"), ("/api/v1/sql", "describe nowhere"), ("/api/v1/sql", "explain select count(*) from nowhere")] {
            let (status, reply) = sent(&endpoint, Request::post(path), &format!(r#"{{"query": "{query}"}}"#)).await;
            assert!(status == StatusCode::NOT_FOUND && reply.contains(r#""kind":"table""#), "{path} {query}: {reply}");
        }
        // What else a question names that is not there is the question's own fault, as it was,
        // and a statement that would change a table is refused for that, whether the table is there or not.
        for query in ["select nothing from generate_series(1, 2)", "select nothing(value) from generate_series(1, 2)", "select value from nothing(1, 2)", "insert into nowhere values (1)", "delete from nowhere"] {
            let (status, reply) = whole(&endpoint, &format!(r#"{{"query": "{query}"}}"#)).await;
            assert_eq!((status, reply["kind"].as_str()), (StatusCode::BAD_REQUEST, Some("question")), "{query}: {reply}");
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_statement_that_does_not_read_is_refused_alike_as_a_question_and_as_a_plan() {
        let endpoint = endpoint(Limits::default());
        // One that would put rows in, take rows out, or make or unmake a table, of a table that
        // is not there and of none: no question, whichever path it is sent to.
        let statements = [
            "insert into nowhere values (1)",
            "insert into nowhere select value from generate_series(1, 2)",
            "delete from nowhere",
            "delete from nowhere where value = 1",
            "update nowhere set value = 1",
            "truncate table nowhere",
            "drop table nowhere",
            "create table made as select 1 as one",
            "create table made as select * from nowhere",
        ];
        for path in ["/api/v1/sql", "/api/v1/explain"] {
            for query in statements {
                let (status, reply) = sent(&endpoint, Request::post(path), &format!(r#"{{"query": "{query}"}}"#)).await;
                let reply: Value = serde_json::from_str(&reply).unwrap_or_else(|err| panic!("{path} {query}: {err}: {reply}"));
                assert_eq!((status, reply["kind"].as_str()), (StatusCode::BAD_REQUEST, Some("question")), "{path} {query}: {reply}");
            }
        }
        // A question's plan that names a table that is not there is still told so.
        let (status, reply) = sent(&endpoint, Request::post("/api/v1/explain"), r#"{"query": "select count(*) from nowhere"}"#).await;
        assert!(status == StatusCode::NOT_FOUND && reply.contains(r#""kind":"table""#), "{reply}");
    }

    #[tokio::test]
    async fn the_release_is_told() {
        let (status, reply) = sent(&endpoint(Limits::default()), Request::get("/api/v1/version"), "").await;
        let reply: Value = serde_json::from_str(&reply).unwrap();
        assert_eq!(status, StatusCode::OK);
        assert_eq!((reply["program"].as_str(), reply["version"].as_str()), (Some("siglake-query"), Some(siglake::version::NUMBER)));
        // The commit it was built from, where the build was told it.
        assert_eq!(reply["commit"].as_str(), siglake::version::commit());
        assert!(reply["commit"].is_null() || reply["commit"].as_str().is_some_and(|commit| !commit.is_empty()));
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_tables_attributes_are_asked_of_as_a_question_is() {
        use crate::kept::tests::{made, scratch};
        let dir = scratch("attributes");
        let catalog = siglake::catalog::Catalog::memory();
        for name in ["acme.logs", "other.logs"] {
            made(Some(&catalog), &dir, name, siglake::batch::Shape::Otel).await;
        }
        let engine = Arc::new(Engine::with_catalog(&[], &crate::Options::default(), Some(catalog)).unwrap());
        let open = Endpoint::new(engine.clone(), None, true, Limits { time: Some(Duration::from_secs(20)), ..Limits::default() });
        // A list and what may be missing of it, as JSON whatever form its
        // asker takes rows in.
        for (path, body, list) in [("/api/v1/attributes", json!({"table": "acme.logs"}), "keys"), ("/api/v1/attributes/values", json!({"table": "acme.logs", "key": "service_name"}), "values")] {
            let (status, headers, reply) = replied(&open, Request::post(path).header("accept", "text/csv, application/x-ndjson"), &body.to_string()).await;
            assert_eq!((status, header(&headers, "content-type")), (StatusCode::OK, Some("application/json")), "{path}: {reply}");
            let reply: Value = serde_json::from_str(&reply).unwrap();
            assert!(reply[list].is_array() && reply["complete"] == true && reply["incomplete"] == json!([]) && reply["stats"]["elapsed_ms"].is_number(), "{path}: {reply}");
            assert_eq!(sent(&open, Request::get(path), "").await.0, StatusCode::NOT_FOUND);
            // What cannot be read, and what is not there.
            for (body, status, kind) in [(json!({"tables": "acme.logs"}), StatusCode::BAD_REQUEST, "request"), (json!({"table": "acme.nothing", "key": "k"}), StatusCode::NOT_FOUND, "table")] {
                let mut body = body;
                if list == "keys" {
                    body.as_object_mut().unwrap().remove("key");
                }
                let (told, reply) = sent(&open, Request::post(path), &body.to_string()).await;
                assert!(told == status && reply.contains(&format!(r#""kind":"{kind}""#)), "{path} {body}: {told} {reply}");
            }
        }
        // An answer of more bytes than one sent whole may be is refused with its status, in words
        // of what is asked, and a question left at work is told of with the workspace it names.
        let small = Endpoint::new(engine.clone(), None, true, Limits { answer_bytes: Some(10), ..Limits::default() });
        for (path, body) in [("/api/v1/attributes", r#"{"table": "ACME.logs"}"#), ("/api/v1/attributes/values", r#"{"table": "acme.logs", "key": "service_name"}"#)] {
            let (status, reply) = sent(&small, Request::post(path), body).await;
            assert!(status == StatusCode::INSUFFICIENT_STORAGE && reply.contains(r#""kind":"memory""#) && reply.contains(r#"ask for fewer with \"limit\""#), "{path}: {status} {reply}");
            assert_eq!(workspaces_named(&engine, &Asked::of_attributes(body.as_bytes(), &small.limits, path.ends_with("values")).unwrap().query), ["acme"]);
        }
        // So is one whose keys are found in fewer bytes than it takes to tell them.
        let rows = crate::provider::attributes::tests::records(0..500, |i| [json!({format!("k{i}"): "v"}), json!({}), json!({})]);
        let (location, store, mut table) = crate::short::tests::made_as(&dir.join("keys"), "logs", siglake::iceberg::TableOptions::default()).await;
        crate::short::tests::put_with(&store, &mut table, "f0", &rows, siglake::batch::Shape::Otel, false, &siglake::parquet_out::ParquetOptions::default(), "seg3").await;
        let of_keys = Arc::new(Engine::with_catalog(&[("logs".to_string(), location)], &crate::Options::default(), None).unwrap());
        for (bytes, answered) in [(15_000, false), (100_000, true)] {
            let held = Endpoint::new(of_keys.clone(), None, true, Limits { answer_bytes: Some(bytes), ..Limits::default() });
            let (status, reply) = sent(&held, Request::post("/api/v1/attributes"), r#"{"table": "logs"}"#).await;
            assert!((status == StatusCode::OK) == answered && reply.len() <= bytes, "{bytes}: {status}, {} bytes", reply.len());
            assert!(answered || reply.contains(&format!("the answer is of more than {bytes} bytes")), "{reply}");
        }
        assert_eq!(["select 1 from acme.logs", "select 1 from", "{}"].map(|text| workspaces_named(&engine, text)), [vec!["acme".to_string()], vec![], vec![]]);
        // It has no more time than any question, and may ask for less.
        let given = |body: Value| Asked::of_attributes(body.to_string().as_bytes(), &open.limits, false).unwrap().within.time;
        assert_eq!([given(json!({"table": "l"})), given(json!({"table": "l", "timeout_ms": 5})), given(json!({"table": "l", "timeout_ms": 90_000}))], [20_000, 5, 20_000].map(|ms| Some(Duration::from_millis(ms))));

        // A token asks of its own workspaces, and is not told whether another has the table.
        let path = std::env::temp_dir().join(format!("siglake-query-attributes-{}.json", std::process::id()));
        std::fs::write(&path, r#"{"tokens": [{"name": "dashboards", "token": "ask-acme", "ask": ["acme"]}]}"#).unwrap();
        let closed = Endpoint::new(engine, Some(Arc::new(Tokens::open(&path).unwrap())), true, Limits::default());
        for (path, key) in [("/api/v1/attributes", None), ("/api/v1/attributes/values", Some("service_name"))] {
            for (table, wanted) in [
                ("acme.logs", StatusCode::OK),
                ("acme.nothing", StatusCode::NOT_FOUND),
                ("other.logs", StatusCode::FORBIDDEN),
                ("other.nothing", StatusCode::FORBIDDEN),
                ("logs", StatusCode::FORBIDDEN),
                // However SQL lets it be written, as SQL reads it.
                ("ACME.Logs", StatusCode::OK),
                (r#""acme" . "logs""#, StatusCode::OK),
                (r#""ACME".logs"#, StatusCode::FORBIDDEN),
                (r#"acme."LOGS""#, StatusCode::NOT_FOUND),
                ("OTHER.logs", StatusCode::FORBIDDEN),
                (r#""other"."logs""#, StatusCode::FORBIDDEN),
                ("datafusion.acme.logs", StatusCode::OK),
                ("datafusion.other.logs", StatusCode::FORBIDDEN),
                ("other.acme.logs", StatusCode::NOT_FOUND),
            ] {
                let body = key.map_or(json!({"table": table}), |key| json!({"table": table, "key": key}));
                let (status, reply) = sent(&closed, Request::post(path).header("authorization", "Bearer ask-acme"), &body.to_string()).await;
                assert!(status == wanted && (status != StatusCode::FORBIDDEN || reply.contains(crate::NOT_FOR)), "{path} {table}: {status} {reply}");
                let in_sql = json!({"query": format!("select count(*) from {table}")});
                assert_eq!(sent(&closed, Request::post("/api/v1/sql").header("authorization", "Bearer ask-acme"), &in_sql.to_string()).await.0, wanted, "{table} in SQL");
            }
            assert_eq!(sent(&closed, Request::post(path), "{}").await.0, StatusCode::UNAUTHORIZED);
        }
        std::fs::remove_file(&path).unwrap();
        let _ = std::fs::remove_dir_all(&dir);
    }

    /// `endpoint`, told that `listed` is allowed as the program tells it.
    pub(super) fn allowing(endpoint: Arc<Endpoint>, listed: &[&str]) -> Arc<Endpoint> {
        endpoint.allows(listed.iter().map(|written| siglake::allowed::listed(written).unwrap()).collect());
        endpoint
    }

    /// A reader that asks for a token, `all of it` being one for every
    /// workspace, and the file of its tokens.
    fn with_tokens(what: &str) -> (Arc<Endpoint>, std::path::PathBuf) {
        let path = std::env::temp_dir().join(format!("siglake-query-allowed-{what}-{}.json", std::process::id()));
        std::fs::write(&path, r#"{"tokens": [{"name": "operators", "token": "all of it", "send": ["*"], "ask": ["*"]}]}"#).unwrap();
        let engine = Engine::with_catalog(&[], &crate::Options::default(), None).unwrap();
        (Endpoint::new(Arc::new(engine), Some(Arc::new(Tokens::open(&path).unwrap())), true, Limits::default()), path)
    }

    /// The reply to `request`, whole: its status, its headers and its body.
    async fn replied(endpoint: &Arc<Endpoint>, request: hyper::http::request::Builder, body: &str) -> (StatusCode, hyper::HeaderMap, String) {
        let response = handle(endpoint.clone(), request.body(Full::new(Bytes::from(body.to_string()))).unwrap()).await.unwrap();
        let (status, headers) = (response.status(), response.headers().clone());
        let body = response.into_body().collect().await.unwrap().to_bytes();
        (status, headers, String::from_utf8(body.to_vec()).unwrap())
    }

    fn header<'a>(headers: &'a hyper::HeaderMap, name: &str) -> Option<&'a str> {
        headers.get(name).map(|value| value.to_str().unwrap())
    }

    /// A body that says when anything of it is asked for.
    struct Seen(Arc<AtomicBool>, Full<Bytes>);

    impl hyper::body::Body for Seen {
        type Data = Bytes;
        type Error = Infallible;

        fn poll_frame(mut self: std::pin::Pin<&mut Self>, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<Result<Frame<Bytes>, Infallible>>> {
            self.0.store(true, Relaxed);
            hyper::body::Body::poll_frame(std::pin::Pin::new(&mut self.1), cx)
        }
    }

    /// Every address of the reader and the method it takes, the
    /// protocol's among them, one that is none of its addresses, and
    /// methods it takes nowhere.
    const ADDRESSES: [(&str, &str); 20] = [
        ("GET", "/readyz"),
        ("GET", "/healthz"),
        ("GET", "/stats"),
        ("GET", "/metrics"),
        ("GET", "/held"),
        ("GET", "/heap"),
        ("GET", "/heap/allocator"),
        ("GET", "/api/v1/version"),
        ("GET", "/api/v1/tables"),
        ("GET", "/api/v1/tables/logs"),
        ("POST", "/api/v1/sql"),
        ("POST", "/api/v1/explain"),
        ("POST", "/api/v1/attributes"),
        ("POST", "/api/v1/attributes/values"),
        ("POST", "/mcp"),
        ("GET", "/no/such/address"),
        ("HEAD", "/stats"),
        ("OPTIONS", "/api/v1/sql"),
        ("DELETE", "/api/v1/sql"),
        ("PUT", "/stats"),
    ];

    const QUESTION: &str = r#"{"query": "select 1 as n"}"#;

    fn by(method: &str, path: &str) -> hyper::http::request::Builder {
        Request::builder().method(method).uri(path)
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_without_tokens_refuses_what_a_page_sends_at_every_address_and_looks_at_nothing_of_it() {
        let endpoint = allowing(endpoint(Limits::default()), &[]);
        for (method, path) in ADDRESSES {
            // An origin the reader was not told of: another site's, the reader's own address as a page would name it, and that of a page with none.
            for origin in ["https://evil.example", "http://127.0.0.1:7280", "null"] {
                let (status, headers, said) = replied(&endpoint, by(method, path).header("origin", origin), QUESTION).await;
                assert_eq!(status, StatusCode::FORBIDDEN, "{method} {path} from {origin}");
                // Said as JSON, with the origin and the flag that lists one; and nothing in the reply lets a page read it.
                assert_eq!(headers.iter().map(|(name, value)| (name.as_str(), value.as_bytes())).collect::<Vec<_>>(), [("content-type", &b"application/json"[..])]);
                let said: Value = serde_json::from_str(&said).unwrap();
                let why = said["error"].as_str().unwrap();
                assert!(said["kind"] == "request" && why.contains(&format!("({origin})")) && why.contains("--allow"), "{said}");
            }
            // A name that is not the machine's own: a reader is held as one on loopback is until it listens elsewhere.
            let (status, _, said) = replied(&endpoint, by(method, path).header("host", "evil.example:7280"), QUESTION).await;
            assert!(status == StatusCode::FORBIDDEN && said.contains("(evil.example)") && said.contains("--allow"), "{method} {path}: {said}");
        }
        // Nothing of a refused request is read: a question's body is never asked for, and no question is counted.
        let read = Arc::new(AtomicBool::new(false));
        for (name, value) in [("origin", "https://evil.example"), ("host", "evil.example")] {
            let response = handle(endpoint.clone(), Request::post("/api/v1/sql").header(name, value).body(Seen(read.clone(), Full::new(Bytes::from(QUESTION)))).unwrap()).await.unwrap();
            assert_eq!((response.status(), read.load(Relaxed)), (StatusCode::FORBIDDEN, false), "{name}");
        }
        assert_eq!(metric(&endpoint, "siglake_query_questions"), 0);
        // Each refusal is counted, by what it was for: those for an origin at the protocol's address by that address, which holds the origin itself,
        // and every other by the reader.
        let (_, _, metrics) = replied(&endpoint, Request::get("/metrics"), "").await;
        let counted = format!("siglake_query_requests_refused{{why=\"origin\"}} {}\nsiglake_query_requests_refused{{why=\"name\"}} {}\n", 3 * (ADDRESSES.len() - 1) + 1, ADDRESSES.len() + 1);
        assert!(metrics.contains(&counted) && metrics.contains("siglake_query_mcp_refused{why=\"origin\"} 3\n"), "{counted} in {metrics}");
        // The same body is read where the request shows no page, and the same addresses answer as they did, under the machine's own names.
        let response = handle(endpoint.clone(), Request::post("/api/v1/sql").header("host", "localhost:7280").body(Seen(read.clone(), Full::new(Bytes::from(QUESTION)))).unwrap()).await.unwrap();
        assert_eq!((response.status(), read.load(Relaxed)), (StatusCode::OK, true));
        for (method, path) in ADDRESSES {
            for host in [Some("127.0.0.1:7280"), Some("localhost"), None] {
                let request = host.into_iter().fold(by(method, path), |request, host| request.header("host", host));
                let (status, headers, _) = replied(&endpoint, request, QUESTION).await;
                let as_it_was = handled(endpoint.clone(), by(method, path).body(Full::new(Bytes::from(QUESTION))).unwrap()).await.unwrap();
                assert_eq!((status, &headers), (as_it_was.status(), as_it_was.headers()), "{method} {path} under {host:?}");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_page_of_a_listed_origin_is_answered_may_read_its_answer_and_is_told_that_it_may_ask() {
        let endpoint = allowing(endpoint(Limits::default()), &["https://app.example.com"]);
        let page = |request: hyper::http::request::Builder| request.header("origin", "https://app.example.com");
        // What it asks is answered, and the reply names its origin, and no other and not every one; and never says that the request may bear what
        // the browser keeps for the reader's address.
        for (method, path, status) in [("GET", "/stats", StatusCode::OK), ("POST", "/api/v1/sql", StatusCode::OK), ("GET", "/api/v1/tables", StatusCode::OK), ("GET", "/no/such/address", StatusCode::NOT_FOUND), ("POST", "/api/v1/explain", StatusCode::OK)] {
            let (answered, headers, _) = replied(&endpoint, page(by(method, path)), QUESTION).await;
            assert_eq!(answered, status, "{method} {path}");
            assert_eq!(header(&headers, "access-control-allow-origin"), Some("https://app.example.com"), "{method} {path}");
            assert_eq!((header(&headers, "vary"), header(&headers, "access-control-expose-headers")), (Some("Origin"), Some(siglake::allowed::READ)));
            assert!(!headers.contains_key("access-control-allow-credentials"), "{headers:?}");
        }
        // So is what is no answer, which the page is to read as well: a question that is none, and one told to come back.
        let (status, headers, _) = replied(&endpoint, page(Request::post("/api/v1/sql")), "not a question").await;
        assert_eq!((status.is_client_error(), header(&headers, "access-control-allow-origin")), (true, Some("https://app.example.com")), "{status}");
        let busy = allowing(super::tests::endpoint(Limits { at_once: Some(0), ..Limits::default() }), &["https://app.example.com"]);
        let (status, headers, _) = replied(&busy, page(Request::post("/api/v1/sql")), QUESTION).await;
        assert!(matches!(status, StatusCode::TOO_MANY_REQUESTS | StatusCode::SERVICE_UNAVAILABLE) && header(&headers, "retry-after").is_some() && header(&headers, "access-control-allow-origin") == Some("https://app.example.com"), "{status} {headers:?}");
        assert!(siglake::allowed::READ.contains("Retry-After"));
        // Its asking whether it may ask is answered at once, with nothing after it: by GET and POST, with the headers it asked to send.
        for path in ["/api/v1/sql", "/stats", "/mcp", "/no/such/address"] {
            let (status, headers, body) = replied(&endpoint, page(by("OPTIONS", path)).header("access-control-request-method", "POST").header("access-control-request-headers", "authorization, content-type"), "").await;
            assert_eq!((status, body.as_str()), (StatusCode::NO_CONTENT, ""), "{path}");
            let mut said: Vec<(&str, &str)> = headers.iter().map(|(name, value)| (name.as_str(), value.to_str().unwrap())).collect();
            said.sort();
            assert_eq!(
                said,
                [
                    ("access-control-allow-headers", "authorization, content-type"),
                    ("access-control-allow-methods", "GET, POST"),
                    ("access-control-allow-origin", "https://app.example.com"),
                    ("access-control-max-age", "600"),
                    ("vary", "Origin, Access-Control-Request-Method, Access-Control-Request-Headers"),
                ],
                "{path}"
            );
        }
        // A request that bears no origin is answered as ever, but that its reply says that replies differ by origin.
        let (status, headers, _) = replied(&endpoint, Request::get("/stats"), "").await;
        assert_eq!((status, header(&headers, "vary"), headers.contains_key("access-control-allow-origin")), (StatusCode::OK, Some("Origin"), false));
        // Another origin is refused as before, its asking whether it may ask too, and is told nothing that lets it read.
        for request in [Request::get("/stats"), by("OPTIONS", "/api/v1/sql").header("access-control-request-method", "POST")] {
            let (status, headers, _) = replied(&endpoint, request.header("origin", "https://evil.example"), "").await;
            assert_eq!((status, header(&headers, "vary"), headers.len()), (StatusCode::FORBIDDEN, Some("Origin"), 2), "{headers:?}");
        }
        // No reply to anyone names every origin, or says that what the browser keeps may be sent.
        for origin in [None, Some("https://app.example.com"), Some("https://evil.example"), Some("null")] {
            for (method, path) in ADDRESSES {
                let request = origin.into_iter().fold(by(method, path), |request, origin| request.header("origin", origin));
                let (_, headers, _) = replied(&endpoint, request.header("access-control-request-method", "POST"), QUESTION).await;
                assert!(!headers.contains_key("access-control-allow-credentials") && header(&headers, "access-control-allow-origin").is_none_or(|named| named == "https://app.example.com" && origin == Some(named)), "{origin:?} {method} {path}: {headers:?}");
            }
        }
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_with_tokens_told_of_nothing_has_nothing_judged_before_its_answering_and_nothing_added_after() {
        let (closed, path) = with_tokens("as-it-did");
        let closed = allowing(closed, &[]);
        // What a page sends and what no page sends, with a token, without one and with one that is nobody's: each reply of the door ([`handle`]) is
        // the reply of what answers a request that the door let through ([`handled`]), in its status and in every header, and in its body but at
        // five addresses, whose bodies say counts that move between two askings. Both are of this build: that what answers there is what answered
        // before any request was held to its origin or its name is read in the change that made the door, and is not this test's to say.
        let shows: [&[(&str, &str)]; 7] = [
            &[],
            &[("origin", "https://evil.example")],
            &[("origin", "null"), ("host", "evil.example:7280")],
            &[("host", "evil.example")],
            &[("host", "127.0.0.1:7280"), ("host", "evil.example")],
            &[("origin", "https://evil.example"), ("access-control-request-method", "POST"), ("access-control-request-headers", "authorization")],
            &[("origin", "https://app.example.com"), ("origin", "https://evil.example")],
        ];
        let mut compared = 0;
        for (method, path) in ADDRESSES.into_iter().chain([("OPTIONS", "/mcp"), ("GET", "/mcp")]) {
            // What changes from one asking to the next of itself (the counts, what is held) is left out of the bodies compared, and nothing else is.
            let steady = !matches!(path, "/stats" | "/metrics" | "/held" | "/heap" | "/heap/allocator");
            for shows in shows {
                for token in [None, Some("Bearer all of it"), Some("Bearer nobodys")] {
                    let asked = || {
                        let request = shows.iter().fold(by(method, path), |request, (name, value)| request.header(*name, *value));
                        let request = token.into_iter().fold(request, |request, token| request.header("authorization", token));
                        request.header("accept", "text/csv").body(Full::new(Bytes::from(QUESTION))).unwrap()
                    };
                    let (now, before) = (handle(closed.clone(), asked()).await.unwrap(), handled(closed.clone(), asked()).await.unwrap());
                    assert_eq!((now.status(), now.headers()), (before.status(), before.headers()), "{method} {path} {shows:?} {token:?}");
                    let (now, before) = (now.into_body().collect().await.unwrap().to_bytes(), before.into_body().collect().await.unwrap().to_bytes());
                    assert!(!steady || now == before, "{method} {path} {shows:?} {token:?}: {now:?} and {before:?}");
                    compared += 1;
                }
            }
        }
        assert_eq!(compared, 22 * 7 * 3);
        // Among them a page's question with a token is answered, and one without is asked for the token: nothing is refused for what shows a page.
        let (status, headers, body) = replied(&closed, Request::post("/api/v1/sql").header("origin", "https://evil.example").header("host", "evil.example").header("authorization", "Bearer all of it").header("accept", "text/csv"), QUESTION).await;
        assert_eq!((status, body.as_str(), headers.contains_key("vary"), headers.contains_key("access-control-allow-origin")), (StatusCode::OK, "n\n1\n", false, false));
        assert_eq!(replied(&closed, Request::post("/api/v1/sql").header("origin", "https://evil.example"), QUESTION).await.0, StatusCode::UNAUTHORIZED);
        // And it counts nothing as refused for either.
        let (_, _, metrics) = replied(&closed, Request::get("/metrics").header("authorization", "Bearer all of it"), "").await;
        assert!(!metrics.contains("siglake_query_requests_refused"), "{metrics}");
        std::fs::remove_file(&path).unwrap();
    }

    #[test]
    fn over_the_wire_a_reader_with_tokens_told_of_nothing_refuses_no_page_and_says_nothing_of_one() {
        let (closed, path) = with_tokens("over-the-wire");
        let (at, _questions) = served(allowing(closed, &[]), 1);
        // On loopback, under a name that is not the machine's own and from an origin it was never told of: what any request is answered, and no line of it is of this.
        for (first, lines) in [("GET /api/v1/version HTTP/1.1", ["host: evil.example", "origin: https://evil.example"]), ("OPTIONS /api/v1/sql HTTP/1.1", ["origin: https://evil.example", "access-control-request-method: POST"]), ("POST /api/v1/sql HTTP/1.1", ["origin: null", "content-length: 0"])] {
            let reply = asked_by(at, first, &lines).to_ascii_lowercase();
            assert!(reply.starts_with("http/1.1 ") && !reply.starts_with("http/1.1 403") && !reply.contains("vary") && !reply.contains("access-control"), "{first}: {reply}");
        }
        std::fs::remove_file(&path).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_with_tokens_refuses_no_origin_and_told_of_no_name_no_name_and_tells_a_listed_page_that_it_may_ask_before_it_asks_for_the_token() {
        let (closed, path) = with_tokens("a-listed-page");
        let closed = allowing(closed, &["https://app.example.com"]);
        let token = |request: hyper::http::request::Builder| request.header("authorization", "Bearer all of it").header("accept", "text/csv");
        // An origin that is not listed is not refused: the token is asked of it as of anyone, and with one it is answered. Nothing lets its page read the reply.
        for origin in ["https://evil.example", "null"] {
            let (status, headers, _) = replied(&closed, Request::post("/api/v1/sql").header("origin", origin), QUESTION).await;
            assert_eq!((status, headers.contains_key("www-authenticate"), headers.contains_key("access-control-allow-origin")), (StatusCode::UNAUTHORIZED, true, false), "{origin}");
            let (status, headers, body) = replied(&closed, token(Request::post("/api/v1/sql")).header("origin", origin), QUESTION).await;
            assert_eq!((status, body.as_str(), headers.contains_key("access-control-allow-origin"), header(&headers, "vary")), (StatusCode::OK, "n\n1\n", false, Some("Origin")), "{origin}");
        }
        // Nor is a name, where none is listed: whoever bears a token is answered under any.
        for host in ["evil.example:7280", "reader.internal", "localhost"] {
            assert_eq!(replied(&closed, token(Request::post("/api/v1/sql")).header("host", host), QUESTION).await.0, StatusCode::OK, "{host}");
        }
        assert_eq!(replied(&closed, token(Request::get("/stats")).header("host", "a").header("host", "b"), "").await.0, StatusCode::OK);
        // The listed page is told that it may read: its answer, and that it is asked for a token where it bears none.
        let (status, headers, _) = replied(&closed, token(Request::post("/api/v1/sql")).header("origin", "https://app.example.com"), QUESTION).await;
        assert_eq!((status, header(&headers, "access-control-allow-origin"), header(&headers, "vary")), (StatusCode::OK, Some("https://app.example.com"), Some("Origin")));
        let (status, headers, _) = replied(&closed, Request::post("/api/v1/sql").header("origin", "https://app.example.com"), QUESTION).await;
        assert_eq!((status, headers.contains_key("www-authenticate"), header(&headers, "access-control-allow-origin")), (StatusCode::UNAUTHORIZED, true, Some("https://app.example.com")));
        assert!(siglake::allowed::READ.contains("WWW-Authenticate") && !headers.contains_key("access-control-allow-credentials"));
        // Its asking whether it may ask bears no token, as a browser sends it, and is answered before one is asked for: at an address that asks for one of every request too.
        for path in ["/api/v1/sql", "/stats", "/mcp"] {
            let (status, headers, _) = replied(&closed, by("OPTIONS", path).header("origin", "https://app.example.com").header("access-control-request-method", "POST").header("access-control-request-headers", "authorization"), "").await;
            assert_eq!((status, header(&headers, "access-control-allow-origin"), header(&headers, "access-control-allow-headers")), (StatusCode::NO_CONTENT, Some("https://app.example.com"), Some("authorization")), "{path}");
        }
        // Only that asking, and only the listed origin's: what is no such asking goes where every request goes, and so does another origin's.
        let (status, _, _) = replied(&closed, by("OPTIONS", "/stats").header("origin", "https://app.example.com"), "").await;
        assert_ne!(status, StatusCode::NO_CONTENT);
        let (status, headers, _) = replied(&closed, by("OPTIONS", "/api/v1/sql").header("origin", "https://evil.example").header("access-control-request-method", "POST"), "").await;
        assert!(status != StatusCode::NO_CONTENT && !headers.contains_key("access-control-allow-origin") && !headers.contains_key("access-control-allow-methods"), "{status} {headers:?}");
        let (status, _, _) = replied(&closed, Request::get("/stats").header("origin", "https://app.example.com").header("access-control-request-method", "POST"), "").await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        // At the protocol's address alone an origin that is not listed is refused with a token as without, in the words every such refusal has; the
        // listed page is asked for its token there as anywhere, and may read that it is.
        let (status, headers, said) = replied(&closed, token(Request::post("/mcp")).header("origin", "https://evil.example"), "{}").await;
        assert!(status == StatusCode::FORBIDDEN && said.contains("(https://evil.example)") && said.contains("--allow") && !headers.contains_key("access-control-allow-origin"), "{status} {said}");
        let (status, headers, _) = replied(&closed, Request::post("/mcp").header("origin", "https://app.example.com"), "{}").await;
        assert_eq!((status, header(&headers, "access-control-allow-origin")), (StatusCode::UNAUTHORIZED, Some("https://app.example.com")));
        // It counts nothing as refused for a name, of which it holds none, and has no such line.
        let (_, _, metrics) = replied(&closed, token(Request::get("/metrics")), "").await;
        assert!(!metrics.contains("siglake_query_requests_refused") && metrics.contains("siglake_query_mcp_refused{why=\"origin\"} 1\n"), "{metrics}");
        std::fs::remove_file(&path).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_with_tokens_told_of_a_name_holds_every_request_to_its_name_and_so_what_it_says_without_a_token() {
        let (closed, path) = with_tokens("a-listed-name");
        let closed = allowing(closed, &["reader.internal"]);
        let token = |request: hyper::http::request::Builder| request.header("authorization", "Bearer all of it").header("accept", "text/csv");
        // What it says to anyone without a token is what a page under a name pointed at it would read by GET: refused under such a name, with a
        // token or without, and nothing in the reply lets a page read it.
        for at in ["/readyz", "/healthz", "/metrics", "/api/v1/version"] {
            for with_a_token in [false, true] {
                let request = Request::get(at).header("host", "evil.example:7280");
                let (status, headers, said) = replied(&closed, if with_a_token { token(request) } else { request }, "").await;
                assert!(status == StatusCode::FORBIDDEN && said.contains("(evil.example)") && said.contains("--allow"), "{at} {with_a_token}: {status} {said}");
                assert_eq!(headers.iter().map(|(name, value)| (name.as_str(), value.as_bytes())).collect::<Vec<_>>(), [("content-type", &b"application/json"[..])], "{at}");
            }
            // Under the listed name, the machine's own, an address in figures or none, they are open as ever.
            for host in [Some("reader.internal:7280"), Some("LOCALHOST"), Some("10.0.0.5:7280"), None] {
                let request = host.into_iter().fold(Request::get(at), |request, host| request.header("host", host));
                assert_eq!(replied(&closed, request, "").await.0, StatusCode::OK, "{at} under {host:?}");
            }
        }
        // So is every other address held: a question that bears its token is refused under a name that was not listed, before the token is
        // looked at, and under the listed one it is answered.
        let (status, _, said) = replied(&closed, token(Request::post("/api/v1/sql")).header("host", "evil.example"), QUESTION).await;
        assert!(status == StatusCode::FORBIDDEN && said.contains("(evil.example)"), "{status} {said}");
        let (status, _, body) = replied(&closed, token(Request::post("/api/v1/sql")).header("host", "reader.internal"), QUESTION).await;
        assert_eq!((status, body.as_str()), (StatusCode::OK, "n\n1\n"));
        assert_eq!(replied(&closed, token(Request::get("/stats")).header("host", "a").header("host", "b"), "").await.0, StatusCode::FORBIDDEN);
        let (status, _, said) = replied(&closed, token(Request::post("/mcp")).header("host", "evil.example"), "{}").await;
        assert!(status == StatusCode::FORBIDDEN && said.contains("(evil.example)"), "{status} {said}");
        // No origin is refused for being one, as nowhere on a reader with tokens but at the protocol's address: under the listed name its
        // request is asked for a token.
        assert_eq!(replied(&closed, Request::post("/api/v1/sql").header("host", "reader.internal").header("origin", "https://evil.example"), QUESTION).await.0, StatusCode::UNAUTHORIZED);
        // What was refused for its name is counted, and said in a scrape that bears no token; there is no line for origins.
        let (_, _, metrics) = replied(&closed, Request::get("/metrics"), "").await;
        assert!(metrics.contains("siglake_query_requests_refused{why=\"name\"} 11\n") && !metrics.contains("siglake_query_requests_refused{why=\"origin\"}"), "{metrics}");
        std::fs::remove_file(&path).unwrap();
    }

    #[tokio::test(flavor = "multi_thread")]
    async fn a_reader_with_tokens_told_of_a_name_refuses_for_the_name_before_it_looks_at_a_token() {
        let (closed, path) = with_tokens("name-before-token");
        let closed = allowing(closed, &["reader.internal"]);
        // Where a token is asked for, a question's address and one at which the reader says of itself what names its tables: under a
        // name that was not listed, a request that bears no token, or one the file does not name, is refused for the name, in the words
        // every such refusal has, and is not asked for a token. Under the listed name the same request is asked for one.
        for (method, at, body) in [("POST", "/api/v1/sql", QUESTION), ("GET", "/stats", "")] {
            for bearer in [None, Some("Bearer nobody's")] {
                let under = |host: &str| bearer.into_iter().fold(by(method, at).header("host", host), |request, bearer| request.header("authorization", bearer));
                let (status, headers, said) = replied(&closed, under("evil.example:7280"), body).await;
                assert!(status == StatusCode::FORBIDDEN && said.contains(r#""kind":"request""#) && said.contains("(evil.example)") && said.contains("--allow"), "{method} {at} {bearer:?}: {status} {said}");
                assert!(!headers.contains_key("www-authenticate"), "{method} {at} {bearer:?}: {headers:?}");
                let (status, headers, said) = replied(&closed, under("reader.internal:7280"), body).await;
                assert!(status == StatusCode::UNAUTHORIZED && headers.contains_key("www-authenticate") && said.contains(r#""kind":"token""#), "{method} {at} {bearer:?}: {status} {said}");
            }
        }
        // Each of the four was counted as refused for its name.
        let (_, _, metrics) = replied(&closed, Request::get("/metrics"), "").await;
        assert!(metrics.contains("siglake_query_requests_refused{why=\"name\"} 4\n"), "{metrics}");
        std::fs::remove_file(&path).unwrap();
    }

    /// What comes back to a request of HTTP/1.1 on a connection of its own:
    /// its first line and `lines` after it.
    fn asked_by(at: SocketAddr, first: &str, lines: &[&str]) -> String {
        over_the_wire(at, format!("{first}\r\n{}connection: close\r\n\r\n", lines.iter().map(|line| format!("{line}\r\n")).collect::<String>()))
    }

    #[test]
    fn over_the_wire_a_reader_on_loopback_holds_a_request_to_the_name_of_its_host() {
        held_over_the_wire_to_the_name_of_its_host("127.0.0.1:0");
    }

    /// The same where the reader listens on another of loopback's
    /// addresses than the first. For Linux only: it answers on every
    /// address of 127.0.0.0/8 unasked, and other systems on 127.0.0.1
    /// alone until they are given more.
    #[cfg(target_os = "linux")]
    #[test]
    fn over_the_wire_a_reader_on_another_of_loopbacks_addresses_holds_a_request_as_on_the_first() {
        held_over_the_wire_to_the_name_of_its_host("127.0.0.2:0");
    }

    fn held_over_the_wire_to_the_name_of_its_host(listen: &str) {
        // Where it listens is told from the address it was bound to.
        let (at, _questions) = served_at(allowing(endpoint(Limits::default()), &["reader.internal"]), 1, listen);
        let at_itself = format!("host: {at}");
        // Under the machine's own name, an address in figures or the listed name, in any case: answered.
        for host in [at_itself.as_str(), "host: localhost", "host: LocalHost.:7280", "host: [::1]:7280", "host: 10.0.0.5", "host: READER.internal:7280", "host:"] {
            let reply = asked_by(at, "GET /api/v1/version HTTP/1.1", &[host]);
            assert!(reply.starts_with("HTTP/1.1 200"), "{listen} {host}: {reply}");
        }
        // With no Host at all, as HTTP/1.0 asks: answered.
        let reply = asked_by(at, "GET /api/v1/version HTTP/1.0", &[]);
        assert!(reply.starts_with("HTTP/1.0 200"), "{listen}: {reply}");
        // Under another name: refused, with the name and the flag, whatever is asked.
        // A name under localhost is such another: only localhost itself is the machine's own.
        for (first, host) in [("GET /api/v1/version HTTP/1.1", "host: evil.example:7280"), ("GET /stats HTTP/1.1", "host: evil.example"), ("GET /api/v1/tables HTTP/1.0", "host: other.internal"), ("POST /api/v1/sql HTTP/1.1", "host: localhost.evil.example"), ("GET /api/v1/version HTTP/1.1", "host: reader.localhost")] {
            let reply = asked_by(at, first, &[host, "content-length: 0"]);
            let name = host.trim_start_matches("host: ").split(':').next().unwrap();
            assert!(reply.starts_with("HTTP/1.") && reply[9..].starts_with("403") && reply.contains(&format!("({name})")) && reply.contains("--allow"), "{listen} {host}: {reply}");
        }
        // A name in the request's first line is held as the Host is.
        let reply = asked_by(at, "GET http://evil.example:7280/api/v1/version HTTP/1.1", &[at_itself.as_str()]);
        assert!(reply.starts_with("HTTP/1.1 403") && reply.contains("(evil.example)"), "{listen}: {reply}");
        // More than one Host is no one name.
        let reply = asked_by(at, "GET /api/v1/version HTTP/1.1", &[at_itself.as_str(), at_itself.as_str()]);
        assert!(reply.starts_with("HTTP/1.1 403") && reply.contains("2 Host headers"), "{listen}: {reply}");
    }

    #[test]
    fn over_http2_a_reader_on_loopback_holds_a_request_to_the_name_of_its_authority() {
        let (at, _questions) = served(allowing(endpoint(Limits::default()), &["reader.internal"]), 1);
        let asker = tokio::runtime::Builder::new_current_thread().enable_all().build().unwrap();
        asker.block_on(async {
            let stream = tokio::net::TcpStream::connect(at).await.unwrap();
            let (mut ask, connection) = hyper::client::conn::http2::Builder::new(TokioExecutor::new()).handshake(TokioIo::new(stream)).await.unwrap();
            let connection = tokio::spawn(connection);
            for (authority, status) in [(at.to_string(), StatusCode::OK), ("localhost:7280".to_string(), StatusCode::OK), ("[::1]:7280".to_string(), StatusCode::OK), ("Reader.Internal".to_string(), StatusCode::OK), ("evil.example:7280".to_string(), StatusCode::FORBIDDEN), ("other.internal".to_string(), StatusCode::FORBIDDEN)] {
                let response = ask.send_request(Request::get(format!("http://{authority}/api/v1/version")).body(Full::new(Bytes::new())).unwrap()).await.unwrap();
                assert_eq!((response.status(), response.version()), (status, hyper::Version::HTTP_2), "{authority}");
                let said = String::from_utf8(response.into_body().collect().await.unwrap().to_bytes().to_vec()).unwrap();
                let name = authority.split(':').next().unwrap();
                assert!(status == StatusCode::OK || said.contains(&format!("({name})")) && said.contains("--allow"), "{authority}: {said}");
            }
            // A Host beside the authority is held as well.
            let response = ask.send_request(Request::get(format!("http://{at}/api/v1/version")).header("host", "evil.example").body(Full::new(Bytes::new())).unwrap()).await.unwrap();
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            connection.abort();
        });
    }

    #[test]
    fn a_reader_that_listens_wider_than_loopback_holds_no_name_until_one_is_listed_and_every_origin_always() {
        // Told nothing: under whatever name, as a Service's or a container's is; and so under a name a page has pointed here, by GET, which is the road
        // that listing a name closes.
        let (at, _questions) = served_at(allowing(endpoint(Limits::default()), &[]), 1, "0.0.0.0:0");
        for host in ["host: reader.observability.svc.cluster.local:7280", "host: reader", "host: evil.example:7280", "host: localhost"] {
            let reply = asked_by(at, "GET /api/v1/tables HTTP/1.1", &[host]);
            assert!(reply.starts_with("HTTP/1.1 200"), "{host}: {reply}");
        }
        // A page's POST under that name bears the page's origin, and is refused wherever the reader listens; so is what a page of another site sends.
        for lines in [["host: evil.example:7280", "origin: http://evil.example:7280"], ["host: reader", "origin: https://evil.example"]] {
            let reply = asked_by(at, "POST /api/v1/sql HTTP/1.1", &[lines[0], lines[1], "content-length: 0"]);
            assert!(reply.starts_with("HTTP/1.1 403") && reply.contains(&format!("({})", lines[1].trim_start_matches("origin: "))), "{lines:?}: {reply}");
        }
        // Told of a name: that name, the machine's own and addresses, and no other.
        let (at, _questions) = served_at(allowing(endpoint(Limits::default()), &[".svc.cluster.local"]), 1, "0.0.0.0:0");
        for (host, answered) in [("host: reader.observability.svc.cluster.local:7280", true), ("host: 10.0.0.5:7280", true), ("host: localhost", true), ("host: evil.example:7280", false), ("host: reader", false)] {
            let reply = asked_by(at, "GET /api/v1/tables HTTP/1.1", &[host]);
            assert_eq!(reply.starts_with("HTTP/1.1 200"), answered, "{host}: {reply}");
            assert_eq!(reply.starts_with("HTTP/1.1 403"), !answered, "{host}: {reply}");
        }
    }
}
