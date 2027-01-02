use super::*;

#[test]
fn slow_startup_inventory_exposes_first_watch_before_the_last_directory() {
    let fixture = tempfile::tempdir().unwrap();
    let root = fixture.path().canonicalize().unwrap().join("root");
    fs::create_dir(&root).unwrap();
    for i in 0..32 {
        fs::create_dir(root.join(format!("directory-{i:02}"))).unwrap();
    }
    let budget = allowance(6, 2, 50);
    let mut fake_marks = Active::new();
    let mut first = None;
    let (ranked, total, gaps) = inventory(
        &BTreeSet::from([root.clone()]),
        &GlobSet::default(),
        None,
        budget,
        None,
        None,
        |observed, path, rank, id| {
            // Virtual clock: a busy shared background budget allows one
            // directory visit every two minutes. No real sleep or extra I/O.
            if fake_marks.len() < budget {
                fake_marks.insert(path.to_owned(), (rank, id));
                first.get_or_insert(observed * 2);
            }
        },
    );
    assert_eq!((total, gaps, ranked.len()), (33, 0, budget));
    assert_eq!(fake_marks.len(), budget);
    assert!(fake_marks.contains_key(&root));
    assert_eq!(
        first,
        Some(2),
        "first watch waited for the entire inventory"
    );
}
