fn needs_download(
    old_checksum: Option<&str>,
    checksum: &str,
    old_size: u64,
    old_mtime: u128,
    size: u64,
    mtime: u128,
) -> bool {
    old_checksum != Some(checksum) || old_size != size || old_mtime != mtime
}

fn can_reuse_checksum(old: Option<&str>, current: &str) -> bool {
    old.is_some_and(|old| old == current && current.starts_with("hash:"))
}

fn regex_anchor(pattern: &str) -> Option<String> {
    let mut best = String::new();
    let mut current = String::new();
    let mut escaped = false;
    let mut in_class = false;
    for ch in pattern.chars() {
        if escaped {
            if !in_class && (ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' || ch == ' ') {
                current.push(ch);
            } else {
                current.clear();
            }
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
        } else if ch == '[' {
            if current.len() > best.len() {
                best.clone_from(&current);
            }
            current.clear();
            in_class = true;
        } else if ch == ']' && in_class {
            in_class = false;
        } else if in_class {
            continue;
        } else if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' || ch == ' ' {
            current.push(ch);
        } else {
            if current.len() > best.len() {
                best.clone_from(&current);
            }
            current.clear();
        }
    }
    if current.len() > best.len() {
        best = current;
    }
    (best.chars().count() >= 3).then_some(best)
}

fn now_ms() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_or(0, |d| d.as_millis() as u64)
}
