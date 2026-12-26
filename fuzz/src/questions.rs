//! A question as far as its plan, in one process: what the parser, the checks and the planner do with any text at all. The drivers ask
//! built readers what answers are right, and how much a question may take; this looks for a text that ends the program.

use std::sync::OnceLock;

use siglake_query::{Engine, Options};
use tokio::runtime::{Builder, Runtime};

pub fn questions(data: &[u8]) {
    static ENGINE: OnceLock<(Runtime, Engine)> = OnceLock::new();
    let Ok(sql) = std::str::from_utf8(data) else { return };
    let (runtime, engine) = ENGINE.get_or_init(|| {
        // The address of a table named `logs`, if there is one to ask about.
        let tables: Vec<(String, String)> = std::env::var("SIGLAKE_FUZZ_TABLE").into_iter().map(|url| ("logs".to_string(), url)).collect();
        (Builder::new_multi_thread().worker_threads(2).enable_all().build().unwrap(), Engine::new(&tables, &Options::default()).expect("an engine"))
    });
    let first = runtime.block_on(engine.explain(sql));
    // Asked twice it is refused twice, or neither time: but for one that is refused for the time its plan takes.
    if first.is_ok() && data.len() < 256 {
        assert!(runtime.block_on(engine.explain(sql)).is_ok(), "planned once and refused when it was asked again");
    }
}
