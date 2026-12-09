#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Personality {
    #[default]
    Native,
    S5cmd,
    S3cmd,
}

impl Personality {
    pub fn parse(s: &str) -> Option<Self> {
        match s.to_ascii_lowercase().as_str() {
            "native" => Some(Self::Native),
            "s5cmd" => Some(Self::S5cmd),
            "s3cmd" => Some(Self::S3cmd),
            _ => None,
        }
    }
}

pub fn detect_personality(argv: &[String]) -> (Personality, Vec<String>) {
    let mut out = argv.to_vec();
    let mut personality = None;
    let mut compat_index = None;
    for i in 1..out.len() {
        if out[i] == "--compat" && i + 1 < out.len() {
            personality = Personality::parse(&out[i + 1]);
            compat_index = personality.map(|_| (i, 2));
            break;
        }
        if let Some(rest) = out[i].strip_prefix("--compat=") {
            personality = Personality::parse(rest);
            compat_index = personality.map(|_| (i, 1));
            break;
        }
    }
    if let Some((index, count)) = compat_index {
        out.drain(index..index + count);
    }
    if personality.is_none() {
        let stem = std::path::Path::new(out.first().map(String::as_str).unwrap_or("s3jet"))
            .file_stem()
            .and_then(|s| s.to_str())
            .unwrap_or("s3jet")
            .to_ascii_lowercase();
        personality = match stem.as_str() {
            "s5cmd" => Some(Personality::S5cmd),
            "s3cmd" => Some(Personality::S3cmd),
            _ => Some(Personality::Native),
        };
    }
    (personality.unwrap_or_default(), out)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn detects_compat() {
        let (p, args) = detect_personality(&["s3jet".into(), "--compat".into(), "s5cmd".into(), "ls".into()]);
        assert_eq!(p, Personality::S5cmd);
        assert_eq!(args[1], "ls");
    }

    #[test]
    fn detects_argv0() {
        let (p, _) = detect_personality(&["/bin/s5cmd".into(), "ls".into()]);
        assert_eq!(p, Personality::S5cmd);
    }
}
