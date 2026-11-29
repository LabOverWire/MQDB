// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::path::{Path, PathBuf};

fn check_username(username: &str) -> Result<(), String> {
    let refused = username.is_empty()
        || username.contains(':')
        || username.starts_with('#')
        || username.trim() != username
        || username.chars().any(char::is_control);
    if refused {
        Err(format!(
            "invalid username {username:?}: it must be non-empty, without ':' or control characters, not start with '#' and not start or end with whitespace"
        ))
    } else {
        Ok(())
    }
}

fn read_user_file(path: &Path) -> Result<String, String> {
    match std::fs::read_to_string(path) {
        Ok(contents) => Ok(contents),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(String::new()),
        Err(e) => Err(format!("cannot read {}: {e}", path.display())),
    }
}

fn write_user_lines(path: &Path, lines: &[&str]) -> Result<(), String> {
    let kept: Vec<&str> = lines
        .iter()
        .copied()
        .filter(|line| !line.is_empty())
        .collect();
    let contents = if kept.is_empty() {
        String::new()
    } else {
        kept.join("\n") + "\n"
    };
    std::fs::write(path, contents).map_err(|e| format!("cannot write {}: {e}", path.display()))
}

pub(crate) fn cmd_passwd(
    username: &str,
    batch: Option<String>,
    delete: bool,
    stdout: bool,
    file: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    check_username(username)?;
    if delete {
        let path = file.ok_or("--file is required for --delete")?;
        let contents = std::fs::read_to_string(&path)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        let prefix = format!("{username}:");
        let remaining: Vec<&str> = contents
            .lines()
            .filter(|line| !line.starts_with(&prefix))
            .collect();
        write_user_lines(&path, &remaining)?;
        eprintln!("Deleted user '{username}' from {}", path.display());
        return Ok(());
    }

    let password = if let Some(p) = batch {
        p
    } else {
        eprint!("Password: ");
        let mut input = String::new();
        std::io::stdin().read_line(&mut input)?;
        input.trim().to_string()
    };

    let hash = mqtt5::broker::auth::PasswordAuthProvider::hash_password(&password)?;

    let line = format!("{username}:{hash}");
    let Some(path) = file.filter(|_| !stdout) else {
        println!("{line}");
        return Ok(());
    };

    let contents = read_user_file(&path)?;
    let prefix = format!("{username}:");
    let found = contents
        .lines()
        .any(|existing| existing.starts_with(&prefix));
    let mut lines: Vec<&str> = contents
        .lines()
        .map(|existing| {
            if existing.starts_with(&prefix) {
                line.as_str()
            } else {
                existing
            }
        })
        .collect();
    if !found {
        lines.push(&line);
    }
    write_user_lines(&path, &lines)?;
    eprintln!(
        "{} user '{username}' in {}",
        if found { "Updated" } else { "Added" },
        path.display()
    );

    Ok(())
}

pub(crate) fn cmd_scram(
    username: &str,
    batch: Option<String>,
    delete: bool,
    stdout: bool,
    file: Option<PathBuf>,
    iterations: u32,
) -> Result<(), Box<dyn std::error::Error>> {
    use mqtt5::broker::auth_mechanisms::{
        generate_scram_credential_line, generate_scram_credential_line_with_iterations,
    };
    use std::collections::HashMap;

    check_username(username)?;
    if iterations < 10000 {
        return Err("iteration count must be at least 10000".into());
    }

    if delete {
        let path = file.ok_or("--file is required for --delete")?;
        let contents = std::fs::read_to_string(&path)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        let prefix = format!("{username}:");
        let remaining: Vec<&str> = contents
            .lines()
            .filter(|line| !line.starts_with(&prefix))
            .collect();
        write_user_lines(&path, &remaining)?;
        eprintln!("Deleted user '{username}' from {}", path.display());
        return Ok(());
    }

    let password = if let Some(p) = batch {
        p
    } else {
        eprint!("Password: ");
        let mut input = String::new();
        std::io::stdin().read_line(&mut input)?;
        input.trim().to_string()
    };

    let line = if iterations == 310_000 {
        generate_scram_credential_line(username, &password)?
    } else {
        generate_scram_credential_line_with_iterations(username, &password, iterations)?
    };

    let Some(path) = file.filter(|_| !stdout) else {
        println!("{line}");
        return Ok(());
    };
    let mut users: HashMap<String, String> = HashMap::new();

    {
        let contents = read_user_file(&path)?;
        for file_line in contents.lines() {
            let trimmed = file_line.trim();
            if trimmed.is_empty() || trimmed.starts_with('#') {
                continue;
            }
            if let Some(uname) = trimmed.split(':').next() {
                users.insert(uname.to_string(), trimmed.to_string());
            }
        }
    }

    let action = if users.contains_key(username) {
        "Updated"
    } else {
        "Added"
    };
    users.insert(username.to_string(), line);

    let mut sorted_names: Vec<&String> = users.keys().collect();
    sorted_names.sort();
    let mut output = String::new();
    for name in sorted_names {
        if let Some(l) = users.get(name) {
            output.push_str(l);
            output.push('\n');
        }
    }
    std::fs::write(&path, &output).map_err(|e| format!("cannot write {}: {e}", path.display()))?;
    eprintln!("{action} user '{username}' in {}", path.display());

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{cmd_passwd, cmd_scram};
    use std::error::Error;

    #[test]
    fn deleting_the_last_user_then_adding_one_leaves_no_blank_line() -> Result<(), Box<dyn Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("passwd.txt");
        cmd_passwd("alice", Some("pw".into()), false, false, Some(path.clone()))?;
        cmd_passwd("alice", None, true, false, Some(path.clone()))?;
        assert_eq!(std::fs::read_to_string(&path)?, "");
        cmd_passwd("carol", Some("pw".into()), false, false, Some(path.clone()))?;
        assert!(std::fs::read_to_string(&path)?.starts_with("carol:"));
        Ok(())
    }

    #[test]
    fn an_unreadable_user_file_is_named_and_left_unchanged() -> Result<(), Box<dyn Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("scram.txt");
        std::fs::write(&path, [0xff, 0xfe, b'\n'])?;
        let error = cmd_scram(
            "alice",
            Some("pw".into()),
            false,
            false,
            Some(path.clone()),
            10000,
        )
        .expect_err("a file that is not UTF-8 is refused")
        .to_string();
        assert!(
            error.starts_with(&format!("cannot read {}", path.display())),
            "{error}"
        );
        assert_eq!(std::fs::read(&path)?, [0xff, 0xfe, b'\n']);
        Ok(())
    }

    #[test]
    fn passwd_refuses_to_rewrite_a_file_it_cannot_read() -> Result<(), Box<dyn Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("passwd.txt");
        std::fs::write(&path, [0xff, b'\n'])?;
        let error = cmd_passwd("alice", Some("pw".into()), false, false, Some(path.clone()))
            .expect_err("a file that is not UTF-8 is refused")
            .to_string();
        assert!(
            error.starts_with(&format!("cannot read {}", path.display())),
            "{error}"
        );
        assert_eq!(std::fs::read(&path)?, [0xff, b'\n']);
        Ok(())
    }

    #[test]
    fn usernames_the_broker_cannot_load_are_refused_by_both_commands() {
        for name in ["", "alice:x", "#alice", " alice", "alice ", "a\nb"] {
            assert!(
                cmd_passwd(name, Some("pw".into()), false, true, None).is_err(),
                "passwd {name:?}"
            );
            assert!(
                cmd_scram(name, Some("pw".into()), false, true, None, 10000).is_err(),
                "scram {name:?}"
            );
        }
        assert!(cmd_passwd("alice.smith@example", Some("pw".into()), false, true, None).is_ok());
    }

    #[test]
    fn passwd_stdout_leaves_the_file_untouched() -> Result<(), Box<dyn Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("passwd.txt");
        cmd_passwd("alice", Some("pw".into()), false, true, Some(path.clone()))?;
        assert!(!path.exists());
        Ok(())
    }

    #[test]
    fn passwd_file_holds_one_line_per_user() -> Result<(), Box<dyn Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("passwd.txt");
        cmd_passwd("alice", Some("pw".into()), false, false, Some(path.clone()))?;
        cmd_passwd("bob", Some("pw".into()), false, false, Some(path.clone()))?;
        cmd_passwd(
            "alice",
            Some("pw2".into()),
            false,
            false,
            Some(path.clone()),
        )?;
        let contents = std::fs::read_to_string(&path)?;
        let users: Vec<&str> = contents
            .lines()
            .map(|line| line.split(':').next().unwrap_or(line))
            .collect();
        assert_eq!(users, ["alice", "bob"]);
        assert!(contents.ends_with('\n'));
        Ok(())
    }
}
