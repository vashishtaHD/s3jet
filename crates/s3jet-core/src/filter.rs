use crate::error::{Result, S3JetError};
use fancy_regex::Regex;
use globset::{GlobBuilder, GlobMatcher};
use std::path::Path;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FilterMode {
    #[default]
    S5cmd,
    S3cmd,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilterAction {
    Include,
    Exclude,
}

#[derive(Debug, Clone)]
enum PatternKind {
    Glob(GlobMatcher),
    Regex(Regex),
}

#[derive(Debug, Clone)]
pub struct FilterRule {
    pub action: FilterAction,
    pub pattern: String,
    kind: PatternKind,
}

impl FilterRule {
    pub fn glob(action: FilterAction, pattern: impl Into<String>) -> Result<Self> {
        let pattern = pattern.into();
        let glob = GlobBuilder::new(&pattern)
            .literal_separator(false)
            .build()
            .map_err(|e| S3JetError::Filter(e.to_string()))?
            .compile_matcher();
        Ok(Self { action, pattern, kind: PatternKind::Glob(glob) })
    }

    pub fn regex(action: FilterAction, pattern: impl Into<String>) -> Result<Self> {
        let pattern = pattern.into();
        let regex = Regex::new(&pattern).map_err(|e| S3JetError::Filter(e.to_string()))?;
        Ok(Self { action, pattern, kind: PatternKind::Regex(regex) })
    }

    pub fn is_match(&self, path: &str) -> bool {
        match &self.kind {
            PatternKind::Glob(g) => g.is_match(path),
            PatternKind::Regex(r) => r.find(path).ok().flatten().is_some(),
        }
    }
}

#[derive(Debug, Clone, Default)]
pub struct FilterEngine {
    pub mode: FilterMode,
    pub rules: Vec<FilterRule>,
}

impl FilterEngine {
    pub fn new(mode: FilterMode) -> Self {
        Self { mode, rules: Vec::new() }
    }

    pub fn add_glob(&mut self, action: FilterAction, pattern: impl Into<String>) -> Result<()> {
        self.rules.push(FilterRule::glob(action, pattern)?);
        Ok(())
    }

    pub fn add_regex(&mut self, action: FilterAction, pattern: impl Into<String>) -> Result<()> {
        self.rules.push(FilterRule::regex(action, pattern)?);
        Ok(())
    }

    pub fn load_file(&mut self, action: FilterAction, regex: bool, path: impl AsRef<Path>) -> Result<()> {
        let text = std::fs::read_to_string(path)?;
        for line in text.lines() {
            let line = line.trim();
            if line.is_empty() || line.starts_with('#') {
                continue;
            }
            if regex {
                self.add_regex(action, line)?;
            } else {
                self.add_glob(action, line)?;
            }
        }
        Ok(())
    }

    pub fn has_include_rules(&self) -> bool {
        self.rules.iter().any(|r| r.action == FilterAction::Include)
    }

    /// Returns true when the path is allowed by the configured personality semantics.
    pub fn allows(&self, path: &str) -> bool {
        if self.rules.is_empty() {
            return true;
        }
        match self.mode {
            FilterMode::S5cmd => {
                if self.rules.iter().any(|r| r.action == FilterAction::Exclude && r.is_match(path)) {
                    return false;
                }
                let includes: Vec<_> = self.rules.iter().filter(|r| r.action == FilterAction::Include).collect();
                includes.is_empty() || includes.iter().any(|r| r.is_match(path))
            }
            FilterMode::S3cmd => {
                let mut allowed = !self.has_include_rules();
                for rule in &self.rules {
                    if rule.is_match(path) {
                        allowed = rule.action == FilterAction::Include;
                    }
                }
                allowed
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s5cmd_exclude_always_wins() {
        let mut f = FilterEngine::new(FilterMode::S5cmd);
        f.add_glob(FilterAction::Exclude, "*.tmp").unwrap();
        f.add_glob(FilterAction::Include, "x.tmp").unwrap();
        assert!(!f.allows("x.tmp"));
    }

    #[test]
    fn s3cmd_include_can_reinclude() {
        let mut f = FilterEngine::new(FilterMode::S3cmd);
        f.add_glob(FilterAction::Exclude, "*.tmp").unwrap();
        f.add_glob(FilterAction::Include, "x.tmp").unwrap();
        assert!(f.allows("x.tmp"));
        assert!(!f.allows("y.tmp"));
    }

    #[test]
    fn regex_rules() {
        let mut f = FilterEngine::new(FilterMode::S5cmd);
        f.add_regex(FilterAction::Exclude, r"(?i)\.log$").unwrap();
        assert!(!f.allows("A.LOG"));
    }
}
