//! Registers search adapters: every file in `src/federation/adapters` becomes
//! a module, so a new source needs no edit anywhere else.
use std::{env, fs, path::Path};

fn registry(files: &[(String, String)]) -> String {
    let mut code = String::new();
    for (module, path) in files {
        code += &format!("#[path = {path:?}]\nmod {module};\n");
    }
    code += "pub(super) static ALL: &[&Source] = &[\n";
    for (module, _) in files {
        code += &format!("    &{module}::SOURCE,\n");
    }
    code + "];\n"
}

fn main() {
    let root = env::var("CARGO_MANIFEST_DIR").expect("cargo sets the manifest directory");
    let out = env::var("OUT_DIR").expect("cargo sets the output directory");
    let directory = Path::new(&root).join("src/federation/adapters");
    println!("cargo:rerun-if-changed={}", directory.display());
    let mut files: Vec<_> = fs::read_dir(&directory)
        .expect("adapter directory")
        .map(|entry| entry.expect("adapter file").path())
        .filter(|path| path.extension().is_some_and(|extension| extension == "rs"))
        .map(|path| {
            let module = path.file_stem().expect("file name").to_string_lossy();
            (module.into_owned(), path.display().to_string())
        })
        .collect();
    files.sort();
    fs::write(
        Path::new(&out).join("federation_adapters.rs"),
        registry(&files),
    )
    .expect("write adapter registry");
}
