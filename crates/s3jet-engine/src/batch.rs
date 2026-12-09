use s3jet_core::{Result, S3JetError};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BatchCommand {
    pub line_number: usize,
    pub argv: Vec<String>,
}

pub fn parse_batch(input: &str) -> Result<Vec<BatchCommand>> {
    let mut out = Vec::new();
    for (idx, raw) in input.lines().enumerate() {
        let line = raw.trim().trim_end_matches('\r');
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let argv = shlex::split(line).ok_or_else(|| S3JetError::Config(format!("unbalanced quote on batch line {}", idx + 1)))?;
        if argv.first().is_some_and(|x| x == "run") {
            return Err(S3JetError::Unsupported("nested run commands are forbidden".into()));
        }
        if !argv.is_empty() {
            out.push(BatchCommand { line_number: idx + 1, argv });
        }
    }
    Ok(out)
}

pub async fn read_batch_source(path: Option<&str>) -> Result<String> {
    if let Some(path) = path.filter(|p| *p != "-") {
        Ok(tokio::fs::read_to_string(path).await?)
    } else {
        use tokio::io::AsyncReadExt;
        let mut s = String::new();
        tokio::io::stdin().read_to_string(&mut s).await?;
        Ok(s)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_batch() {
        let x = parse_batch("# hi\nls s3://b\ncp \"a b\" s3://b/x\r\n").unwrap();
        assert_eq!(x.len(), 2);
        assert_eq!(x[1].argv[1], "a b");
        assert!(parse_batch("run nested").is_err());
    }
}
