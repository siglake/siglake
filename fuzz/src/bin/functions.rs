//! Every function a question may call, by its own name and not its others, with the kinds of argument its signature shows: what `drive/sources.py` keeps in `drive/sources.json`.

use datafusion::execution::SessionStateBuilder;
use datafusion::logical_expr::Signature;
use serde_json::{json, Value};

fn said(name: &str, kind: &str, signature: &Signature) -> Value {
    let takes: Vec<Vec<String>> = signature.type_signature.get_example_types().iter().map(|types| types.iter().map(|t| t.to_string()).collect()).collect();
    json!({ "name": name, "kind": kind, "signature": format!("{:?}", signature.type_signature).chars().take(200).collect::<String>(), "takes": takes })
}

fn main() {
    let state = SessionStateBuilder::new().with_default_features().build();
    let mut all: Vec<Value> = Vec::new();
    all.extend(state.scalar_functions().iter().filter(|(name, f)| *name == f.name()).map(|(name, f)| said(name, "scalar", f.signature())));
    all.extend(siglake_query::udf::all().iter().map(|f| said(f.name(), "scalar", f.signature())));
    all.extend(state.aggregate_functions().iter().filter(|(name, f)| *name == f.name()).map(|(name, f)| said(name, "aggregate", f.signature())));
    all.extend(state.window_functions().iter().filter(|(name, f)| *name == f.name()).map(|(name, f)| said(name, "window", f.signature())));
    all.extend(state.table_functions().keys().map(|name| json!({ "name": name, "kind": "table", "signature": "", "takes": [] })));
    all.sort_by_key(|f| (f["kind"].to_string(), f["name"].to_string()));
    println!("{}", serde_json::to_string(&all).unwrap());
}
