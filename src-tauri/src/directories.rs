use serde::{Deserialize, Serialize};
use std::path::Path;

#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DirectoryRule {
    pub kind: RuleKind,
    pub pattern: String,
    pub dir: String,
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub enum RuleKind {
    Domain,
    Extension,
}

pub fn validate(rules: &mut [DirectoryRule]) -> Result<(), String> {
    for rule in rules {
        rule.pattern = rule.pattern.trim().to_lowercase();
        rule.dir = rule.dir.trim().to_owned();
        if !Path::new(&rule.dir).is_absolute() {
            return Err("规则目录请填写完整的绝对路径".into());
        }
        match rule.kind {
            RuleKind::Domain => {
                let parsed = tauri::Url::parse(&format!("https://{}/", rule.pattern))
                    .map_err(|_| "域名格式无效")?;
                if parsed.host_str() != Some(rule.pattern.as_str())
                    || parsed.port().is_some()
                    || !parsed.username().is_empty()
                    || parsed.password().is_some()
                    || parsed.path() != "/"
                    || parsed.query().is_some()
                    || parsed.fragment().is_some()
                {
                    return Err("域名只填写主机名，例如 example.com".into());
                }
            }
            RuleKind::Extension => {
                rule.pattern = rule.pattern.trim_start_matches('.').to_owned();
                if rule.pattern.is_empty()
                    || !rule
                        .pattern
                        .chars()
                        .all(|c| c.is_ascii_alphanumeric() || c == '.' || c == '-' || c == '_')
                    || rule.pattern.ends_with('.')
                    || rule.pattern.contains("..")
                {
                    return Err("后缀请填写 zip 或 tar.gz 等格式".into());
                }
            }
        }
    }
    Ok(())
}

pub fn select(rules: &[DirectoryRule], url: &str, fallback: &str) -> String {
    let Ok(url) = tauri::Url::parse(url) else {
        return fallback.to_owned();
    };
    let host = url.host_str().unwrap_or_default().trim_end_matches('.');
    let filename = url
        .path()
        .rsplit('/')
        .next()
        .unwrap_or_default()
        .to_lowercase();
    // 域名优先于后缀。同类规则按设置顺序匹配，域名包含其子域名。
    for kind in [RuleKind::Domain, RuleKind::Extension] {
        for rule in rules.iter().filter(|r| r.kind == kind) {
            let matches = match kind {
                RuleKind::Domain => {
                    host == rule.pattern
                        || host
                            .strip_suffix(&rule.pattern)
                            .is_some_and(|prefix| prefix.ends_with('.'))
                }
                RuleKind::Extension => filename.ends_with(&format!(".{}", rule.pattern)),
            };
            if matches {
                return rule.dir.clone();
            }
        }
    }
    fallback.to_owned()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn precedence_and_host_boundaries() {
        let mut rules = vec![
            DirectoryRule {
                kind: RuleKind::Extension,
                pattern: ".ZIP".into(),
                dir: r"C:\archives".into(),
            },
            DirectoryRule {
                kind: RuleKind::Domain,
                pattern: "example.com".into(),
                dir: r"C:\site".into(),
            },
        ];
        validate(&mut rules).unwrap();
        assert_eq!(
            select(
                &rules,
                "https://cdn.example.com/a.ZIP?token=.exe",
                r"C:\default"
            ),
            r"C:\site"
        );
        assert_eq!(
            select(&rules, "https://evil-example.com/a.ZIP#x", r"C:\default"),
            r"C:\archives"
        );
        assert_eq!(
            select(&rules, "https://example.com.evil/a", r"C:\default"),
            r"C:\default"
        );
        assert_eq!(
            select(&rules, "https://other.com/get?name=a.zip", r"C:\default"),
            r"C:\default"
        );
        rules[1].pattern = "example.com/path".into();
        assert!(validate(&mut rules).is_err());
    }
}
