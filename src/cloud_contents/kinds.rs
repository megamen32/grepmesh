//! Decides from a name and a size whether a file is worth downloading for its text.
use std::path::Path;

/// A file of an unknown kind is downloaded to look inside only up to this size.
const LOOK_INSIDE: u64 = 1 << 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Kind {
    /// Download it: text, a document, or small enough to look.
    Read,
    /// Do not; the reason is shown with the answers.
    Leave(&'static str),
}

const ARCHIVES: &[&str] = &[
    "zip", "tar", "gz", "tgz", "bz2", "tbz2", "xz", "txz", "zst", "7z", "rar", "zlib", "lz4", "br",
    "jar", "war", "whl", "deb", "rpm", "apk", "aab", "ipa", "dmg", "pkg", "cab", "crx", "xpi",
    "pack",
];
const MEDIA: &[&str] = &[
    "jpg", "jpeg", "png", "gif", "webp", "heic", "heif", "avif", "bmp", "tif", "tiff", "ico",
    "icns", "psd", "raw", "cr2", "nef", "arw", "dng", "mp4", "mov", "mkv", "avi", "webm", "m4v",
    "mpg", "mpeg", "3gp", "wmv", "flv", "mp3", "wav", "ogg", "oga", "opus", "flac", "m4a", "aac",
    "amr", "pcm", "tgs", "ttf", "otf", "woff", "woff2", "eot",
];
const DATA: &[&str] = &[
    "dump",
    "db",
    "sqlite",
    "sqlite3",
    "mdb",
    "ldb",
    "sst",
    "wal",
    "shm",
    "img",
    "iso",
    "qcow2",
    "vmdk",
    "vdi",
    "vhd",
    "vhdx",
    "bin",
    "dat",
    "exe",
    "dll",
    "so",
    "dylib",
    "a",
    "o",
    "lib",
    "obj",
    "class",
    "pyc",
    "pyo",
    "wasm",
    "onnx",
    "pt",
    "pth",
    "safetensors",
    "gguf",
    "npy",
    "npz",
    "pkl",
    "parquet",
    "idx",
    "rdb",
    "zap",
    "pfl",
    "dvcc",
    "nib",
    "swiftmodule",
    "swiftdoc",
    "session",
];
/// Read whole whatever their size, up to the limit in the settings.
const TEXT: &[&str] = &[
    "txt",
    "md",
    "markdown",
    "rst",
    "adoc",
    "org",
    "tex",
    "log",
    "out",
    "err",
    "csv",
    "tsv",
    "json",
    "jsonl",
    "ndjson",
    "json5",
    "geojson",
    "ipynb",
    "xml",
    "xsd",
    "xsl",
    "html",
    "htm",
    "xhtml",
    "svg",
    "css",
    "scss",
    "sass",
    "less",
    "js",
    "mjs",
    "cjs",
    "jsx",
    "ts",
    "tsx",
    "mts",
    "cts",
    "vue",
    "svelte",
    "astro",
    "map",
    "yaml",
    "yml",
    "toml",
    "ini",
    "cfg",
    "conf",
    "cnf",
    "properties",
    "plist",
    "service",
    "timer",
    "socket",
    "lock",
    "sum",
    "mod",
    "py",
    "pyi",
    "rb",
    "php",
    "pl",
    "pm",
    "lua",
    "r",
    "jl",
    "go",
    "rs",
    "c",
    "h",
    "cc",
    "cpp",
    "cxx",
    "hpp",
    "hh",
    "m",
    "mm",
    "swift",
    "java",
    "kt",
    "kts",
    "groovy",
    "gradle",
    "scala",
    "clj",
    "cs",
    "fs",
    "vb",
    "dart",
    "ex",
    "exs",
    "erl",
    "hs",
    "ml",
    "zig",
    "nim",
    "asm",
    "s",
    "sol",
    "proto",
    "graphql",
    "sql",
    "sh",
    "bash",
    "zsh",
    "fish",
    "ps1",
    "bat",
    "cmd",
    "mk",
    "cmake",
    "dockerfile",
    "tf",
    "hcl",
    "nix",
    "tmpl",
    "tpl",
    "templ",
    "j2",
    "hbs",
    "ejs",
    "diff",
    "patch",
    "po",
    "pot",
    "srt",
    "vtt",
    "sub",
    "ass",
    "eml",
    "mbox",
    "ics",
    "vcf",
    "strings",
    "tmx",
    "bib",
];

/// The last ending of the name in lower case; `.bashrc` and `README` have none.
fn ending(path: &str) -> Option<String> {
    let name = path.rsplit('/').next().unwrap_or(path);
    let (stem, ending) = name.rsplit_once('.')?;
    (!stem.is_empty()).then(|| ending.to_lowercase())
}

pub fn kind(path: &str, size: Option<u64>, largest: u64) -> Kind {
    if crate::secret_search::is_secret_file(path) {
        return Kind::Leave("may hold passwords or keys");
    }
    let Some(size) = size else {
        return Kind::Leave("online documents without a file");
    };
    let ending = ending(path);
    let is = |list: &[&str]| ending.as_deref().is_some_and(|e| list.contains(&e));
    if is(ARCHIVES) {
        Kind::Leave("archives")
    } else if is(MEDIA) {
        Kind::Leave("pictures, sound, video and fonts")
    } else if is(DATA) {
        Kind::Leave("databases, disk images and programs")
    } else if is(TEXT) || anydoc::Format::from_path(Path::new(path)).is_some() {
        match size <= largest {
            true => Kind::Read,
            false => Kind::Leave("text files and documents over the size limit"),
        }
    } else if size <= LOOK_INSIDE {
        Kind::Read
    } else {
        Kind::Leave("files of an unknown kind over 1 MiB")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_name_and_a_size_decide() {
        let leave = |path, size| match kind(path, size, 100 << 20) {
            Kind::Read => "",
            Kind::Leave(why) => why,
        };
        for path in [
            "a/README",
            "logs/big.LOG",
            "заметки/Договор аренды.docx",
            "notes/invoice.pdf",
            "x/.bashrc",
            "odd.ending",
        ] {
            assert_eq!(leave(path, Some(1000)), "", "{path}");
        }
        for (path, size, why) in [
            ("notes/old.zip", Some(10), "archives"),
            ("a/b.JPG", Some(10), "pictures, sound, video and fonts"),
            ("blob.bin", Some(10), "databases, disk images and programs"),
            ("app/.env", Some(10), "may hold passwords or keys"),
            ("home/.ssh/config", Some(10), "may hold passwords or keys"),
            ("sheet", None, "online documents without a file"),
            (
                "disk-image",
                Some(2 << 20),
                "files of an unknown kind over 1 MiB",
            ),
            (
                "all.json",
                Some(200 << 20),
                "text files and documents over the size limit",
            ),
        ] {
            assert_eq!(leave(path, size), why, "{path}");
        }
        assert_eq!(leave("big.log", Some(50 << 20)), "");
    }
}
