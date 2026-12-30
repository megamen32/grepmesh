//! A search job shows the files somebody looks for before what programs wrote.
use crate::{
    backend::LocalBackend, index::IndexManager, jobs::SearchJobs, mcp::MeshService,
    topology::Topology,
};
use serde_json::{json, Value};
use std::{fs, path::PathBuf, time::Duration};

async fn first_paths(files: &[(&str, &str)], question: Value) -> Vec<String> {
    let temp = tempfile::Builder::new().prefix("home").tempdir().unwrap();
    let home = temp.path().join("home");
    let documents: Vec<(PathBuf, String)> = files
        .iter()
        .map(|(name, body)| (home.join(name), format!("{body}\n")))
        .collect();
    for (path, body) in &documents {
        fs::create_dir_all(path.parent().unwrap()).unwrap();
        fs::write(path, body).unwrap();
    }
    let indexed: Vec<_> = documents
        .iter()
        .map(|(path, body)| (path.as_path(), body.as_str()))
        .collect();
    let mut local = LocalBackend::new("test", &home, Default::default());
    local.index =
        IndexManager::cached_test_index(&home, temp.path().join("index.sqlite"), &indexed);
    let jobs = SearchJobs::default();
    let id = jobs
        .start(
            MeshService::new(local, Topology::new("test", vec![])),
            serde_json::from_value(question).unwrap(),
        )
        .unwrap();
    while jobs.is_running(&id) {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let answer = jobs.status(&id, None, None).unwrap();
    let mut paths: Vec<String> = answer["results"]
        .as_array()
        .unwrap()
        .iter()
        .map(|hit| hit["path"].as_str().unwrap())
        .map(|path| path[home.to_str().unwrap().len() + 1..].to_owned())
        .collect();
    paths.dedup();
    paths
}

#[tokio::test]
async fn files_of_the_named_project_are_shown_before_program_state() {
    // More state files than an answer holds, all read by the index before the project.
    let state: Vec<_> = (0..90)
        .map(|n| {
            (
                format!(".agent/run-{n:02}.jsonl"),
                format!("exmanager seen {n}"),
            )
        })
        .collect();
    let mut files: Vec<(&str, &str)> = state.iter().map(|(a, b)| (&**a, &**b)).collect();
    files.push(("notes/tools.md", "exmanager is a tool"));
    files.push(("projects/exmanager/README.md", "The exmanager plan"));
    let paths = first_paths(&files, json!({"query": "exmanager"})).await;
    assert_eq!(
        paths[..2],
        ["projects/exmanager/README.md", "notes/tools.md"]
    );
    assert!(paths[2].starts_with(".agent/"), "state is still found");
}

#[tokio::test]
async fn without_ranking_the_order_is_by_path() {
    let files = [
        ("z/exmanager/README.md", "exmanager one"),
        ("a/run.jsonl", "exmanager two"),
    ];
    let paths = first_paths(&files, json!({"query": "exmanager", "rank": false})).await;
    assert_eq!(paths, ["a/run.jsonl", "z/exmanager/README.md"]);
}
