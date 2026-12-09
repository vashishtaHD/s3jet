use crate::compat::Personality;

const SINGLE_DASH_LONG: &[&str] = &[
    "sse", "sse-kms-key-id", "acl", "use-header", "meta-directive", "metadata-directive",
    "storage-class", "cache-control", "expires", "content-type", "content-encoding",
    "content-disposition", "part-size", "concurrency", "numworkers", "endpoint-url",
    "no-sign-request", "dry-run", "json", "stat", "log", "profile", "credentials-file",
    "show-progress", "sp", "exclude", "include", "exclude-from", "include-from",
    "rexclude", "rinclude", "rexclude-from", "rinclude-from", "delete", "size-only",
    "skip-existing", "check-md5", "force", "recursive", "help", "version", "no-verify-ssl",
    "use-list-objects-v1", "request-payer", "retry-count", "checksum", "memory-limit",
    "max-delete", "raw", "full-path", "query", "input-serialization", "output-serialization",
    "if-match", "expires-in", "method", "install-completion", "no-follow-symlinks", "config",
    "ca-certs", "ssl-cert", "ssl-key", "no-check-certificate", "no-check-hostname",
    "no-connection-pooling", "signature-v2",
];

/// Normalizes Go-style single-dash long flags in s5cmd compatibility mode. Values are never
/// rewritten and no token after a literal `--` is touched.
pub fn normalize_args(personality: Personality, args: Vec<String>) -> Vec<String> {
    if personality == Personality::S3cmd {
        return args.into_iter().enumerate().map(|(i, token)| {
            if i == 0 { return token; }
            match token.as_str() {
                "-r" => "--recursive".into(), "-n" => "--dry-run".into(), "-f" => "--force".into(),
                "-c" => "--config".into(), "-P" => "--acl-public".into(), "-e" => "--encrypt".into(),
                "-H" => "--humanize".into(), "-l" => "--long-listing".into(), "-p" => "--preserve".into(),
                "-M" => "--guess-mime-type".into(), "-m" => "--mime-type".into(), "-D" => "--restore-days".into(),
                "-F" => "--follow-symlinks".into(), "-s" => "--ssl".into(), "-q" => "--quiet".into(),
                "-v" => "--verbose".into(), "-d" => "--debug".into(),
                _ => token,
            }
        }).collect();
    }
    if personality != Personality::S5cmd {
        return args;
    }
    let mut out = Vec::with_capacity(args.len());
    let mut literal_tail = false;
    let mut expect_value = false;
    for (i, token) in args.into_iter().enumerate() {
        if i == 0 {
            out.push(token);
            continue;
        }
        if literal_tail {
            out.push(token);
            continue;
        }
        if token == "--" {
            literal_tail = true;
            out.push(token);
            continue;
        }
        if expect_value {
            expect_value = false;
            out.push(token);
            continue;
        }
        if token.starts_with('-') && !token.starts_with("--") && token.len() > 2 {
            let body = &token[1..];
            let name = body.split('=').next().unwrap_or(body);
            if SINGLE_DASH_LONG.contains(&name) {
                if !body.contains('=') && takes_value(name) {
                    expect_value = true;
                }
                out.push(format!("-{token}"));
                continue;
            }
        } else if token.starts_with("--") && !token.contains('=') && takes_value(token.trim_start_matches('-')) {
            expect_value = true;
        }
        out.push(token);
    }
    out
}

fn takes_value(name: &str) -> bool {
    matches!(name, "sse" | "sse-kms-key-id" | "acl" | "use-header" | "meta-directive" | "metadata-directive" |
        "storage-class" | "cache-control" | "expires" | "content-type" | "content-encoding" |
        "content-disposition" | "part-size" | "concurrency" | "numworkers" | "endpoint-url" |
        "log" | "profile" | "credentials-file" | "exclude" | "include" | "exclude-from" |
        "include-from" | "rexclude" | "rinclude" | "rexclude-from" | "rinclude-from" |
        "retry-count" | "checksum" | "memory-limit" | "max-delete" | "query" |
        "input-serialization" | "output-serialization" | "if-match" | "expires-in" | "method" |
        "install-completion" | "config" | "ca-certs" | "ssl-cert" | "ssl-key" | "metadata")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn normalizes_only_flags() {
        let x = normalize_args(
            Personality::S5cmd,
            vec!["s5cmd".into(), "cp".into(), "-sse=AES256".into(), "-part-size=16".into(), "file".into(), "--".into(), "-sse".into()],
        );
        assert_eq!(x[2], "--sse=AES256");
        assert_eq!(x[3], "--part-size=16");
        assert_eq!(x[4], "file");
        assert_eq!(x[6], "-sse");
    }

    #[test]
    fn values_starting_with_dash_are_not_rewritten() {
        let x = normalize_args(Personality::S5cmd, vec!["s5cmd".into(), "cp".into(), "--metadata".into(), "-acl".into(), "a".into(), "s3://b/x".into()]);
        assert_eq!(x[3], "-acl");
    }
}
