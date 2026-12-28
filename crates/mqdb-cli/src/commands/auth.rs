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

fn names_user(line: &str, username: &str) -> bool {
    line.trim()
        .split_once(':')
        .is_some_and(|(name, _)| name.trim() == username)
}

fn names_scram_user(line: &str, username: &str) -> bool {
    let trimmed = line.trim();
    !trimmed.starts_with('#') && trimmed.split(':').next() == Some(username)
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

fn replace_user_line<'a>(
    contents: &'a str,
    line: &'a str,
    names_the_user: impl Fn(&str) -> bool,
) -> (Vec<&'a str>, bool) {
    let mut found = false;
    let mut lines: Vec<&str> = contents
        .lines()
        .filter_map(|existing| {
            if !names_the_user(existing) {
                Some(existing)
            } else if found {
                None
            } else {
                found = true;
                Some(line)
            }
        })
        .collect();
    if !found {
        lines.push(line);
    }
    (lines, found)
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
        let remaining: Vec<&str> = contents
            .lines()
            .filter(|line| !names_user(line, username))
            .collect();
        write_user_lines(&path, &remaining)?;
        eprintln!("Deleted the user from {}", path.display());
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
    let (lines, found) =
        replace_user_line(&contents, &line, |existing| names_user(existing, username));
    write_user_lines(&path, &lines)?;
    eprintln!(
        "{} the user in {}",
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

    check_username(username)?;
    if username.contains(',') {
        return Err("SCRAM usernames cannot contain ','".into());
    }
    if iterations < 10000 {
        return Err("iteration count must be at least 10000".into());
    }

    if delete {
        let path = file.ok_or("--file is required for --delete")?;
        let contents = std::fs::read_to_string(&path)
            .map_err(|e| format!("cannot read {}: {e}", path.display()))?;
        let remaining: Vec<&str> = contents
            .lines()
            .filter(|line| !names_scram_user(line, username))
            .collect();
        write_user_lines(&path, &remaining)?;
        eprintln!("Deleted the user from {}", path.display());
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
    let contents = read_user_file(&path)?;
    let (lines, found) = replace_user_line(&contents, &line, |existing| {
        names_scram_user(existing, username)
    });
    write_user_lines(&path, &lines)?;
    eprintln!(
        "{} the user in {}",
        if found { "Updated" } else { "Added" },
        path.display()
    );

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
    fn delete_and_update_match_a_user_written_with_surrounding_spaces() -> Result<(), Box<dyn Error>>
    {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("passwd.txt");
        std::fs::write(&path, " alice:OLD\nalice:NEW\nbob:B\n")?;
        cmd_passwd("alice", Some("pw".into()), false, false, Some(path.clone()))?;
        let updated = std::fs::read_to_string(&path)?;
        assert_eq!(
            updated
                .lines()
                .filter(|line| line.trim().starts_with("alice:"))
                .count(),
            1
        );
        cmd_passwd("alice", None, true, false, Some(path.clone()))?;
        assert_eq!(std::fs::read_to_string(&path)?, "bob:B\n");
        Ok(())
    }

    #[test]
    fn scram_delete_keeps_a_line_the_broker_loads_as_another_user() -> Result<(), Box<dyn Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("scram.txt");
        std::fs::write(&path, "alice :s:1:k:k\nalice:s:1:k:k\nbob:s:1:k:k\n")?;
        cmd_scram("alice", None, true, false, Some(path.clone()), 10000)?;
        assert_eq!(
            std::fs::read_to_string(&path)?,
            "alice :s:1:k:k\nbob:s:1:k:k\n"
        );
        Ok(())
    }

    #[test]
    fn scram_add_keeps_every_line_of_other_users() -> Result<(), Box<dyn Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("scram.txt");
        let others = "# admins\nbob:s:1:k:k\nbob:malformed\n";
        std::fs::write(&path, others)?;
        cmd_scram(
            "alice",
            Some("pw".into()),
            false,
            false,
            Some(path.clone()),
            10000,
        )?;
        let contents = std::fs::read_to_string(&path)?;
        assert!(contents.starts_with(others), "{contents}");
        assert_eq!(
            contents
                .lines()
                .filter(|line| line.starts_with("alice:"))
                .count(),
            1
        );
        Ok(())
    }

    #[test]
    fn scram_update_replaces_the_user_lines_in_place() -> Result<(), Box<dyn Error>> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("scram.txt");
        std::fs::write(
            &path,
            "bob:s:1:k:k\nalice:OLD\ncarol:s:1:k:k\nalice:OLDER\n",
        )?;
        cmd_scram(
            "alice",
            Some("pw".into()),
            false,
            false,
            Some(path.clone()),
            10000,
        )?;
        let contents = std::fs::read_to_string(&path)?;
        let names: Vec<&str> = contents
            .lines()
            .map(|line| line.split(':').next().unwrap_or(line))
            .collect();
        assert_eq!(names, ["bob", "alice", "carol"]);
        assert!(
            contents
                .lines()
                .all(|line| line != "alice:OLD" && line != "alice:OLDER"),
            "{contents}"
        );
        Ok(())
    }

    #[test]
    fn scram_refuses_a_username_with_a_comma() {
        assert!(cmd_scram("a,b", Some("pw".into()), false, true, None, 10000).is_err());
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
