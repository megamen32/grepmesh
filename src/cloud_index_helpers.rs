fn regex_anchor(pattern: &str) -> Option<String> {
    let mut best = String::new();
    let mut current = String::new();
    let mut escaped = false;
    for ch in pattern.chars() {
        if escaped {
            if ch.is_ascii_alphanumeric() || ch == '_' || ch == '-' || ch == ' ' {
                current.push(ch);
            } else {
                current.clear();
            }
            escaped = false;
        } else if ch == '\\' {
            escaped = true;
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
