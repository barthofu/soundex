/// Normalizes whitespace and trims a metadata string for consistent indexing/deduplication.
pub fn normalize_text(input: &str) -> String {
    input
        .split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .trim()
        .to_string()
}

/// Normalizes common streaming URLs into `(platform, external_id)` pairs when recognizable.
pub fn parse_platform_ref(raw_url: &str) -> Option<(String, String)> {
    let trimmed = raw_url.trim();
    if let Some(rest) = trimmed.strip_prefix("https://open.spotify.com/track/") {
        let id = rest.split(['?', '/']).next()?.trim();
        if !id.is_empty() {
            return Some(("spotify".to_string(), id.to_string()));
        }
    }
    if let Some(rest) = trimmed
        .strip_prefix("https://www.youtube.com/watch?v=")
        .or_else(|| trimmed.strip_prefix("https://music.youtube.com/watch?v="))
        .or_else(|| trimmed.strip_prefix("https://youtu.be/"))
    {
        let id = rest.split(['&', '?', '/']).next()?.trim();
        if !id.is_empty() {
            return Some(("youtube".to_string(), id.to_string()));
        }
    }
    if let Some(rest) = trimmed.strip_prefix("https://soundcloud.com/") {
        let clean = rest.split('?').next()?.trim_end_matches('/');
        if clean.contains('/') {
            return Some(("soundcloud".to_string(), clean.to_string()));
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_spotify_and_youtube_urls() {
        assert_eq!(
            parse_platform_ref("https://open.spotify.com/track/4uLU6hMCjMI75M1A2tKUQC?si=abc"),
            Some(("spotify".into(), "4uLU6hMCjMI75M1A2tKUQC".into()))
        );
        assert_eq!(
            parse_platform_ref("https://music.youtube.com/watch?v=dQw4w9WgXcQ&list=RD"),
            Some(("youtube".into(), "dQw4w9WgXcQ".into()))
        );
        assert_eq!(
            parse_platform_ref("https://soundcloud.com/artist/track-name?in=set"),
            Some(("soundcloud".into(), "artist/track-name".into()))
        );
    }
}
