// Copyright 2025-2026 LabOverWire. All rights reserved.
// SPDX-License-Identifier: AGPL-3.0-only

use std::path::PathBuf;

pub(crate) fn cmd_passwd(
    username: &str,
    batch: Option<String>,
    delete: bool,
    stdout: bool,
    file: Option<PathBuf>,
) -> Result<(), Box<dyn std::error::Error>> {
    if delete {
        let path = file.ok_or("--file is required for --delete")?;
        let contents = std::fs::read_to_string(&path)?;
        let prefix = format!("{username}:");
        let remaining: Vec<&str> = contents
            .lines()
            .filter(|line| !line.starts_with(&prefix))
            .collect();
        std::fs::write(&path, remaining.join("\n") + "\n")?;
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

    let contents = match std::fs::read_to_string(&path) {
        Ok(contents) => contents,
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => String::new(),
        Err(e) => return Err(e.into()),
    };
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
    std::fs::write(&path, lines.join("\n") + "\n")?;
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

    if username.contains(':') {
        return Err("username cannot contain ':' character".into());
    }
    if iterations < 10000 {
        return Err("iteration count must be at least 10000".into());
    }

    if delete {
        let path = file.ok_or("--file is required for --delete")?;
        let contents = std::fs::read_to_string(&path)?;
        let prefix = format!("{username}:");
        let remaining: Vec<&str> = contents
            .lines()
            .filter(|line| !line.starts_with(&prefix))
            .collect();
        std::fs::write(&path, remaining.join("\n") + "\n")?;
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

    if path.exists() {
        let contents = std::fs::read_to_string(&path)?;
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
    std::fs::write(&path, &output)?;
    eprintln!("{action} user '{username}' in {}", path.display());

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::cmd_passwd;
    use std::error::Error;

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
