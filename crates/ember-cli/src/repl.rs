//! Interactive REPL for ember.
//!
//! Uses rustyline for readline editing, history, and tab-completion.
//! Commands are tokenized and sent as raw RESP3 arrays with no client-side
//! validation. The server handles everything.

use std::borrow::Cow;
use std::io::Write;
use std::path::{Path, PathBuf};
use std::process::ExitCode;

use colored::Colorize;
use ember_client::{Client, ClientConfig, ClientError, TlsClientConfig};
use ember_protocol::Frame;
use rustyline::completion::{Completer, Pair};
use rustyline::error::ReadlineError;
use rustyline::highlight::Highlighter;
use rustyline::hint::Hinter;
use rustyline::history::DefaultHistory;
use rustyline::validate::Validator;
use rustyline::{CompletionType, Config, Context, Editor, Helper};

use crate::commands::{
    command_names, commands_by_group, find_command, find_subcommand_doc, subcommands,
};
use crate::connect::{self, AuthCredentials};
use crate::format::{format_response, DIM, GREEN, RED, RESET};

const BOLD_CYAN: &str = "\x1b[1;36m";

/// Local-only commands that the REPL handles without sending to the server.
const LOCAL_COMMANDS: &[&str] = &["HELP", "QUIT", "EXIT", "CLEAR"];

/// Runs the interactive REPL loop.
///
/// Blocks the calling thread. Uses `tokio::runtime::Runtime` internally
/// because rustyline needs the main thread for terminal I/O.
pub(crate) fn run_repl(
    host: &str,
    port: u16,
    auth: Option<&AuthCredentials>,
    tls: Option<&TlsClientConfig>,
) -> ExitCode {
    let rt = match connect::create_runtime() {
        Ok(rt) => rt,
        Err(code) => return code,
    };

    let mut conn = match rt.block_on(connect::connect_and_auth(host, port, auth, tls)) {
        Ok(c) => c,
        Err(code) => return code,
    };

    let config = Config::builder()
        .completion_type(CompletionType::List)
        .build();

    let mut rl = match Editor::with_config(config) {
        Ok(editor) => editor,
        Err(e) => {
            eprintln!("{}", format!("failed to create editor: {e}").red());
            rt.block_on(conn.disconnect());
            return ExitCode::FAILURE;
        }
    };
    rl.set_helper(Some(EmberHelper::new()));

    let history_path = history_file();
    if let Some(ref path) = history_path {
        let _ = rl.load_history(path);
    }

    let prompt = format!("{host}:{port}> ");
    let mut session = ReplSession {
        host,
        port,
        conn,
        reconnect_auth: auth.cloned(),
        reconnect_cfg: connect::client_config(tls),
    };

    loop {
        let line = match rl.readline(&prompt) {
            Ok(line) => line,
            Err(ReadlineError::Interrupted) => continue,
            Err(ReadlineError::Eof) => break,
            Err(e) => {
                eprintln!("{}", format!("readline error: {e}").red());
                break;
            }
        };

        let trimmed = line.trim();
        if trimmed.is_empty() {
            continue;
        }

        let tokenized = tokenize(trimmed);
        let secret = match &tokenized {
            Ok(tokens) => tokens_have_secret(tokens),
            Err(_) => raw_line_has_secret(trimmed),
        };
        if !secret {
            let _ = rl.add_history_entry(trimmed);
        }

        match handle_local_command(trimmed) {
            LocalAction::Continue => continue,
            LocalAction::Exit => break,
            LocalAction::NotLocal => {}
        }

        let tokens = match tokenized {
            Ok(t) if !t.is_empty() => t,
            Ok(_) => continue,
            Err(e) => {
                eprintln!("{}", format!("parse error: {e}").red());
                continue;
            }
        };

        if !session.send_or_reconnect(&rt, &tokens) {
            break;
        }
    }

    if let Some(ref path) = history_path {
        save_history_private(&mut rl, path);
    }

    rt.block_on(session.conn.disconnect());
    ExitCode::SUCCESS
}

enum LocalAction {
    Continue,
    Exit,
    NotLocal,
}

fn handle_local_command(trimmed: &str) -> LocalAction {
    let first_word = trimmed.split_whitespace().next().unwrap_or("");
    if first_word.eq_ignore_ascii_case("quit") || first_word.eq_ignore_ascii_case("exit") {
        return LocalAction::Exit;
    }
    if first_word.eq_ignore_ascii_case("clear") {
        print!("\x1B[2J\x1B[1;1H");
        let _ = std::io::stdout().flush();
        return LocalAction::Continue;
    }
    if first_word.eq_ignore_ascii_case("help") {
        handle_help(trimmed);
        return LocalAction::Continue;
    }
    LocalAction::NotLocal
}

struct ReplSession<'a> {
    host: &'a str,
    port: u16,
    conn: Client,
    reconnect_auth: Option<AuthCredentials>,
    reconnect_cfg: ClientConfig,
}

/// Returns the canonical command name if `tokens` would put the connection into
/// streaming push mode (`SUBSCRIBE`, `PSUBSCRIBE`, or `MONITOR`), which cannot
/// share the REPL's request/response loop without desynchronizing replies.
fn unsupported_repl_streaming_cmd(tokens: &[String]) -> Option<&'static str> {
    let cmd = tokens.first()?;
    if cmd.eq_ignore_ascii_case("subscribe") {
        Some("SUBSCRIBE")
    } else if cmd.eq_ignore_ascii_case("psubscribe") {
        Some("PSUBSCRIBE")
    } else if cmd.eq_ignore_ascii_case("monitor") {
        Some("MONITOR")
    } else {
        None
    }
}

impl ReplSession<'_> {
    /// Sends `tokens` over the active connection, reconnecting if the socket broke.
    /// Returns `false` if reconnection failed and the REPL should exit.
    fn send_or_reconnect(&mut self, rt: &tokio::runtime::Runtime, tokens: &[String]) -> bool {
        if let Some(cmd) = unsupported_repl_streaming_cmd(tokens) {
            eprintln!(
                "{}",
                format!(
                    "{cmd} is not supported in interactive REPL mode: streaming commands require a dedicated connection (use non-REPL mode or a client library)"
                )
                .yellow()
            );
            return true;
        }

        match rt.block_on(self.conn.send(tokens)) {
            Ok(frame) => {
                update_reconnect_auth(&mut self.reconnect_auth, tokens, &frame);
                println!("{}", format_response(&frame));
                true
            }
            // A failure partway through a reply leaves the connection unusable,
            // so establish a fresh one.
            Err(e) if self.conn.is_broken() => {
                if !matches!(e, ClientError::Disconnected) {
                    eprintln!("{}", format!("error: {e}").red());
                }
                eprintln!("{}", "connection lost, reconnecting...".yellow());
                match rt.block_on(connect::connect_raw_with_auth(
                    self.host,
                    self.port,
                    self.reconnect_auth.as_ref(),
                    &self.reconnect_cfg,
                )) {
                    Ok(new_conn) => {
                        self.conn = new_conn;
                        eprintln!("{}", "reconnected".green());
                        true
                    }
                    Err(e) => {
                        eprintln!("{}", format!("reconnection failed: {e}").red());
                        false
                    }
                }
            }
            Err(e) => {
                eprintln!("{}", format!("error: {e}").red());
                true
            }
        }
    }
}

/// Saves REPL history after ensuring the file exists with `0o600` permissions
/// on Unix so history entries are never written to a world-readable file.
fn save_history_private(rl: &mut Editor<EmberHelper, DefaultHistory>, path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
        if let Ok(file) = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .mode(0o600)
            .open(path)
        {
            let _ = file.set_permissions(std::fs::Permissions::from_mode(0o600));
        }
    }
    let _ = rl.save_history(path);
}

/// Handles the `help` local command (`help`, `help <cmd>`, `help <cmd> <sub>`).
fn handle_help(input: &str) {
    let mut parts = input.split_whitespace();
    let _ = parts.next(); // skip "help"

    let Some(name) = parts.next() else {
        println!("{}", "ember commands:".bold());
        println!();
        for (group, cmds) in commands_by_group() {
            println!("  {}:", group.bold());
            for cmd in cmds {
                println!("    {:<20} {}", cmd.name, cmd.summary.dimmed());
            }
            println!();
        }
        println!(
            "type {} for details on a specific command.",
            "help <command>".bold()
        );
        return;
    };

    let Some(cmd) = find_command(name) else {
        println!("unknown command '{name}'. try just 'help' for a list.");
        return;
    };

    let subs = subcommands(cmd.name);
    if let Some(sub) = parts.next() {
        if let Some(&matched) = subs.iter().find(|s| s.eq_ignore_ascii_case(sub)) {
            if let Some(sub_doc) = find_subcommand_doc(cmd.name, matched) {
                if sub_doc.args.is_empty() {
                    println!("  {} {}", sub_doc.parent.bold(), sub_doc.name.bold());
                } else {
                    println!(
                        "  {} {} {}",
                        sub_doc.parent.bold(),
                        sub_doc.name.bold(),
                        sub_doc.args.dimmed()
                    );
                }
                println!("  {}", sub_doc.summary);
                println!("  group: {}", cmd.group);
                return;
            }
            println!("  {} {}", cmd.name.bold(), matched.bold());
            println!("  {} {}", cmd.name.dimmed(), cmd.args.dimmed());
            println!("  {}", cmd.summary);
            println!("  group: {}", cmd.group);
            return;
        }
        if !subs.is_empty() {
            println!(
                "unknown subcommand '{} {}'. available: {}",
                cmd.name,
                sub,
                subs.join(", ")
            );
            return;
        }
    }

    println!(
        "  {} {}\n  {}\n  group: {}",
        cmd.name.bold(),
        cmd.args.dimmed(),
        cmd.summary,
        cmd.group,
    );
    if !subs.is_empty() {
        println!("  subcommands: {}", subs.join(", ").dimmed());
    }
}

/// Returns the path to the history file.
fn history_file() -> Option<PathBuf> {
    dirs::home_dir().map(|home| home.join(".emberkv_history"))
}

// tokenizer

/// Tokenizes a command string into individual arguments.
///
/// Handles double-quoted and single-quoted strings with backslash
/// escapes inside double quotes. Unquoted tokens are split on whitespace.
///
/// # Errors
///
/// Returns an error on unmatched quotes or a trailing backslash.
pub(crate) fn tokenize(input: &str) -> Result<Vec<String>, String> {
    let mut tokens = Vec::new();
    let mut current = String::new();
    let mut in_token = false;
    let mut chars = input.chars().peekable();

    while let Some(&ch) = chars.peek() {
        match ch {
            ' ' | '\t' => {
                if in_token {
                    tokens.push(std::mem::take(&mut current));
                    in_token = false;
                }
                chars.next();
            }
            '"' => {
                in_token = true;
                chars.next();
                loop {
                    match chars.next() {
                        None => return Err("unmatched double quote".into()),
                        Some('"') => break,
                        Some('\\') => match chars.next() {
                            Some(escaped) => current.push(escaped),
                            None => return Err("trailing backslash".into()),
                        },
                        Some(c) => current.push(c),
                    }
                }
            }
            '\'' => {
                in_token = true;
                chars.next();
                loop {
                    match chars.next() {
                        None => return Err("unmatched single quote".into()),
                        Some('\'') => break,
                        Some(c) => current.push(c),
                    }
                }
            }
            _ => {
                in_token = true;
                current.push(ch);
                chars.next();
            }
        }
    }

    if in_token {
        tokens.push(current);
    }

    Ok(tokens)
}

// rustyline helper (completer, hinter, highlighter)

struct EmberHelper {
    color: bool,
}

impl EmberHelper {
    fn new() -> Self {
        Self {
            color: colored::control::SHOULD_COLORIZE.should_colorize(),
        }
    }

    #[cfg(test)]
    fn with_color(color: bool) -> Self {
        Self { color }
    }
}

impl Helper for EmberHelper {}

/// Returns `true` if `haystack` starts with `needle` ignoring ASCII case.
fn starts_with_ignore_ascii_case(haystack: &str, needle: &str) -> bool {
    haystack
        .get(..needle.len())
        .is_some_and(|prefix| prefix.eq_ignore_ascii_case(needle))
}

impl Completer for EmberHelper {
    type Candidate = Pair;

    fn complete(
        &self,
        line: &str,
        pos: usize,
        _ctx: &Context<'_>,
    ) -> rustyline::Result<(usize, Vec<Pair>)> {
        let prefix = &line[..pos];

        // Second token: complete subcommands for multi-word commands.
        if let Some((first, rest)) = prefix.split_once(' ') {
            let subs = subcommands(first.trim());
            if !subs.is_empty() && !rest.contains(' ') {
                let trimmed = rest.trim_start();
                let start = prefix.len() - trimmed.len();
                let matches = subs
                    .iter()
                    .filter(|s| starts_with_ignore_ascii_case(s, trimmed))
                    .map(|s| Pair {
                        display: (*s).to_string(),
                        replacement: format!("{s} "),
                    })
                    .collect();
                return Ok((start, matches));
            }
            return Ok((pos, vec![]));
        }

        // First token: complete command names + local commands.
        let mut matches: Vec<Pair> = command_names()
            .filter(|name| starts_with_ignore_ascii_case(name, prefix))
            .map(|name| Pair {
                display: name.to_string(),
                replacement: format!("{name} "),
            })
            .collect();

        for &local in LOCAL_COMMANDS {
            if starts_with_ignore_ascii_case(local, prefix) {
                matches.push(Pair {
                    display: local.to_string(),
                    replacement: format!("{} ", local.to_lowercase()),
                });
            }
        }

        Ok((0, matches))
    }
}

impl Hinter for EmberHelper {
    type Hint = String;

    fn hint(&self, line: &str, pos: usize, _ctx: &Context<'_>) -> Option<Self::Hint> {
        if pos != line.len() {
            return None;
        }

        let trimmed = line.trim_start();
        let (first, after_space) = trimmed.split_once(' ')?;

        // For multi-word commands, hint available subcommands or complete the partial token.
        let subs = subcommands(first);
        if !subs.is_empty() {
            if after_space.trim().is_empty() || !after_space.contains(' ') {
                let partial = after_space.trim();
                if partial.is_empty() {
                    return Some(subs.join("|"));
                }
                for &sub in subs {
                    if starts_with_ignore_ascii_case(sub, partial)
                        && !sub.eq_ignore_ascii_case(partial)
                    {
                        return Some(sub[partial.len()..].to_string());
                    }
                }
            }
            return None;
        }

        if let Some(cmd) = find_command(first) {
            if !cmd.args.is_empty() && after_space.trim().is_empty() {
                return Some(cmd.args.to_string());
            }
        }

        None
    }
}

impl Highlighter for EmberHelper {
    fn highlight<'l>(&self, line: &'l str, _pos: usize) -> Cow<'l, str> {
        if line.is_empty() || !self.color {
            return Cow::Borrowed(line);
        }

        let trimmed = line.trim_start();
        let leading_ws = &line[..line.len() - trimmed.len()];
        let (first, rest) = match trimmed.split_once(' ') {
            Some((f, r)) => (f, Some(r)),
            None => (trimmed, None),
        };

        let is_known = find_command(first).is_some()
            || LOCAL_COMMANDS.iter().any(|c| c.eq_ignore_ascii_case(first));

        let cmd_color = if is_known { BOLD_CYAN } else { RED };
        let mut out = String::with_capacity(line.len() + 32);
        out.push_str(leading_ws);
        out.push_str(cmd_color);
        out.push_str(first);
        out.push_str(RESET);

        if let Some(rest) = rest {
            out.push(' ');
            push_highlighted_quotes(&mut out, rest);
        }

        Cow::Owned(out)
    }

    fn highlight_prompt<'b, 's: 'b, 'p: 'b>(
        &'s self,
        prompt: &'p str,
        _default: bool,
    ) -> Cow<'b, str> {
        Cow::Borrowed(prompt)
    }

    fn highlight_hint<'h>(&self, hint: &'h str) -> Cow<'h, str> {
        if !self.color {
            return Cow::Borrowed(hint);
        }
        Cow::Owned(format!("{DIM}{hint}{RESET}"))
    }

    fn highlight_char(
        &self,
        _line: &str,
        _pos: usize,
        _kind: rustyline::highlight::CmdKind,
    ) -> bool {
        self.color
    }
}

/// Appends `s` to `out`, wrapping single- and double-quoted literals in green.
fn push_highlighted_quotes(out: &mut String, s: &str) {
    let mut chars = s.chars();

    while let Some(ch) = chars.next() {
        if ch == '"' || ch == '\'' {
            out.push_str(GREEN);
            out.push(ch);
            while let Some(c) = chars.next() {
                out.push(c);
                if c == ch {
                    break;
                }
                if ch == '"' && c == '\\' {
                    if let Some(esc) = chars.next() {
                        out.push(esc);
                    }
                }
            }
            out.push_str(RESET);
        } else {
            out.push(ch);
        }
    }
}

impl Validator for EmberHelper {}

/// Updates stored reconnect credentials when an interactive `AUTH <password>`
/// or `AUTH <username> <password>` command succeeds with `+OK`.
fn update_reconnect_auth(
    reconnect_auth: &mut Option<AuthCredentials>,
    tokens: &[String],
    response: &Frame,
) {
    if !matches!(response, Frame::Simple(s) if s == "OK") {
        return;
    }
    let Some(cmd) = tokens.first() else {
        return;
    };
    if !cmd.eq_ignore_ascii_case("auth") {
        return;
    }
    match tokens.len() {
        2 => *reconnect_auth = Some(AuthCredentials::password_only(&tokens[1])),
        3 => *reconnect_auth = Some(AuthCredentials::user_and_password(&tokens[1], &tokens[2])),
        _ => {}
    }
}

/// Fail-closed secret check used when tokenization fails (e.g. unclosed quotes).
fn raw_line_has_secret(line: &str) -> bool {
    let normalized: String = line
        .chars()
        .filter(|&c| c != '"' && c != '\'' && c != '\\')
        .map(|c| c.to_ascii_lowercase())
        .collect();
    normalized.contains("auth") || normalized.contains("pass") || normalized.contains("setuser")
}

/// Checks already-tokenized command arguments for password/auth commands:
/// `AUTH`, `HELLO` or `MIGRATE` with `AUTH`/`AUTH2`, `ACL SETUSER`, or
/// `CONFIG SET` of a password/auth setting (`requirepass`, `masterauth`, etc.).
fn tokens_have_secret(tokens: &[String]) -> bool {
    let tok = |i: usize| tokens.get(i).map(String::as_str).unwrap_or("");
    let t0 = tok(0);
    if t0.eq_ignore_ascii_case("auth") {
        return true;
    }
    if t0.eq_ignore_ascii_case("acl") {
        return tok(1).eq_ignore_ascii_case("setuser");
    }
    if t0.eq_ignore_ascii_case("hello") || t0.eq_ignore_ascii_case("migrate") {
        return tokens
            .iter()
            .skip(1)
            .any(|w| w.eq_ignore_ascii_case("auth") || w.eq_ignore_ascii_case("auth2"));
    }
    if t0.eq_ignore_ascii_case("config") && tok(1).eq_ignore_ascii_case("set") {
        return tokens
            .get(2..)
            .unwrap_or_default()
            .iter()
            .step_by(2)
            .any(|param| {
                let param = param.to_ascii_lowercase();
                param.contains("pass") || param.contains("auth")
            });
    }
    false
}

#[cfg(test)]
fn has_secret(line: &str) -> bool {
    match tokenize(line.trim()) {
        Ok(tokens) => tokens_have_secret(&tokens),
        Err(_) => raw_line_has_secret(line),
    }
}

#[cfg(test)]
mod tests {
    use ember_protocol::Frame;
    use rustyline::completion::Completer;
    use rustyline::highlight::Highlighter;
    use rustyline::hint::Hinter;
    use rustyline::history::DefaultHistory;
    use rustyline::Context;

    use super::{
        has_secret, push_highlighted_quotes, tokenize, unsupported_repl_streaming_cmd,
        update_reconnect_auth, EmberHelper, ReplSession, BOLD_CYAN, GREEN, RED,
    };
    use crate::connect::{self, AuthCredentials};

    #[test]
    fn commands_with_passwords_stay_out_of_history() {
        for line in [
            "AUTH secret",
            "\"auth\" secret",
            "\"au\"th secret",
            "'au'\"th\" secret",
            "ACL SETUSER alice on >pw",
            "ACL \"SET\"USER alice on >pw",
            "MIGRATE host 6379 k 0 5000 AUTH pw",
            "MIGRATE host 6379 k 0 5000 \"AU\"TH pw",
            "MIGRATE host 6379 k 0 5000 \"AU\"TH2 user pw",
            "HELLO 3 AUTH user pw",
            "HELLO 3 \"au\"th user pw",
            "CONFIG SET requirepass pw",
            "CONFIG SET \"req\"uirepass pw",
            "CONFIG SET maxmemory 1gb \"req\"uirepass pw",
            "CONFIG SET masterauth pw",
            "config set MASTERAUTH pw",
            // Unclosed quotes / malformed lines containing sensitive keywords fail closed.
            "AUTH \"secret",
            "\"au\"th 'secret",
            "AUTH \"secret\\",
            "ACL SETUSER alice on >\"secret",
            "CONFIG SET \"req\"uirepass \"secret",
            "SET note \"my password",
        ] {
            assert!(has_secret(line), "{line}");
        }
        for line in [
            "GET k",
            "GET auth",
            "ACL LIST",
            "CONFIG SET maxmemory 1gb",
            "SET key \"unclosed",
        ] {
            assert!(!has_secret(line), "{line}");
        }
    }

    #[test]
    fn update_reconnect_auth_tracks_successful_interactive_auth() {
        let mut creds = None;

        // Failed AUTH must not store credentials.
        update_reconnect_auth(
            &mut creds,
            &["AUTH".into(), "wrong".into()],
            &Frame::Error("WRONGPASS invalid".into()),
        );
        assert!(creds.is_none());

        // Non-AUTH command with +OK must not modify credentials.
        update_reconnect_auth(
            &mut creds,
            &["SET".into(), "k".into(), "v".into()],
            &Frame::Simple("OK".into()),
        );
        assert!(creds.is_none());

        // AUTH <pw> with +OK stores password-only credentials.
        update_reconnect_auth(
            &mut creds,
            &["auth".into(), "pw1".into()],
            &Frame::Simple("OK".into()),
        );
        assert_eq!(creds, Some(AuthCredentials::password_only("pw1")));

        // Failed subsequent AUTH keeps the previously working credentials.
        update_reconnect_auth(
            &mut creds,
            &["AUTH".into(), "alice".into(), "bad".into()],
            &Frame::Error("WRONGPASS".into()),
        );
        assert_eq!(creds, Some(AuthCredentials::password_only("pw1")));

        // AUTH <user> <pw> with +OK updates to ACL credentials.
        update_reconnect_auth(
            &mut creds,
            &["AUTH".into(), "alice".into(), "pw2".into()],
            &Frame::Simple("OK".into()),
        );
        assert_eq!(
            creds,
            Some(AuthCredentials::user_and_password("alice", "pw2"))
        );

        // Wrong arity AUTH does not corrupt stored credentials.
        update_reconnect_auth(&mut creds, &["AUTH".into()], &Frame::Simple("OK".into()));
        assert_eq!(
            creds,
            Some(AuthCredentials::user_and_password("alice", "pw2"))
        );
    }

    #[test]
    fn tokenize_simple() {
        assert_eq!(tokenize("SET foo bar").unwrap(), vec!["SET", "foo", "bar"]);
    }

    #[test]
    fn tokenize_extra_whitespace() {
        assert_eq!(tokenize("  GET   key  ").unwrap(), vec!["GET", "key"]);
    }

    #[test]
    fn tokenize_double_quotes() {
        assert_eq!(
            tokenize(r#"SET key "hello world""#).unwrap(),
            vec!["SET", "key", "hello world"],
        );
    }

    #[test]
    fn tokenize_single_quotes() {
        assert_eq!(
            tokenize("SET key 'hello world'").unwrap(),
            vec!["SET", "key", "hello world"],
        );
    }

    #[test]
    fn tokenize_escaped_quote() {
        assert_eq!(
            tokenize(r#"SET key "say \"hi\"""#).unwrap(),
            vec!["SET", "key", r#"say "hi""#],
        );
    }

    #[test]
    fn tokenize_backslash_in_double_quotes() {
        assert_eq!(
            tokenize(r#"SET key "a\\b""#).unwrap(),
            vec!["SET", "key", r"a\b"],
        );
    }

    #[test]
    fn tokenize_single_quotes_no_escaping() {
        assert_eq!(
            tokenize(r"SET key 'a\b'").unwrap(),
            vec!["SET", "key", r"a\b"],
        );
    }

    #[test]
    fn tokenize_empty_quoted_string() {
        assert_eq!(tokenize(r#"SET key """#).unwrap(), vec!["SET", "key", ""]);
    }

    #[test]
    fn tokenize_unmatched_quotes() {
        assert!(tokenize(r#"SET key "hello"#).is_err());
        assert!(tokenize("SET key 'hello").is_err());
    }

    #[test]
    fn tokenize_empty_and_whitespace() {
        assert_eq!(tokenize("").unwrap(), Vec::<String>::new());
        assert_eq!(tokenize("   ").unwrap(), Vec::<String>::new());
    }

    #[test]
    fn tokenize_adjacent_quoted_and_unquoted() {
        assert_eq!(tokenize(r#""foo"bar"#).unwrap(), vec!["foobar"]);
    }

    #[test]
    fn tokenize_tabs() {
        assert_eq!(tokenize("GET\tkey").unwrap(), vec!["GET", "key"]);
    }

    // -- highlighter tests --

    #[test]
    fn highlight_known_command_bold_cyan() {
        let h = EmberHelper::with_color(true);
        let result = h.highlight("SET key val", 0);
        assert!(result.contains(BOLD_CYAN));
        assert!(result.contains("SET"));
    }

    #[test]
    fn highlight_unknown_command_red() {
        let h = EmberHelper::with_color(true);
        let result = h.highlight("FOOBAR key", 0);
        assert!(result.contains(RED));
        assert!(result.contains("FOOBAR"));
    }

    #[test]
    fn highlight_local_command_bold_cyan() {
        let h = EmberHelper::with_color(true);
        let result = h.highlight("help SET", 0);
        assert!(result.contains(BOLD_CYAN));
    }

    #[test]
    fn highlight_memory_command_bold_cyan() {
        let h = EmberHelper::with_color(true);
        let result = h.highlight("MEMORY USAGE mykey", 0);
        assert!(result.contains(BOLD_CYAN));
    }

    #[test]
    fn highlight_disabled_emits_no_ansi() {
        let h = EmberHelper::with_color(false);
        let line = r#"SET key "hello""#;
        assert_eq!(h.highlight(line, 0).as_ref(), line);
        assert_eq!(h.highlight_hint("key value").as_ref(), "key value");
    }

    #[test]
    fn highlight_empty_line() {
        let h = EmberHelper::with_color(true);
        assert_eq!(h.highlight("", 0).as_ref(), "");
    }

    #[test]
    fn highlight_quoted_strings_green() {
        let mut out = String::new();
        push_highlighted_quotes(&mut out, r#" "hello world""#);
        assert!(out.contains(GREEN));
    }

    // -- hinter & completer tests --

    #[test]
    fn hint_shows_args_for_known_command() {
        let h = EmberHelper::with_color(false);
        let history = DefaultHistory::new();
        let hint = h.hint("SET ", 4, &Context::new(&history));
        assert!(hint.unwrap().contains("key"));
    }

    #[test]
    fn hint_shows_subcommands_for_cluster_and_memory() {
        let h = EmberHelper::with_color(false);
        let history = DefaultHistory::new();

        let cluster_hint = h.hint("CLUSTER ", 8, &Context::new(&history)).unwrap();
        assert!(
            !cluster_hint.starts_with(' '),
            "hint must not prepend extra space: {cluster_hint:?}"
        );
        assert!(cluster_hint.contains("INFO"));

        let memory_hint = h.hint("MEMORY ", 7, &Context::new(&history)).unwrap();
        assert!(
            !memory_hint.starts_with(' '),
            "hint must not prepend extra space: {memory_hint:?}"
        );
        assert!(memory_hint.contains("USAGE"));
    }

    #[test]
    fn hint_none_for_unknown_command() {
        let h = EmberHelper::with_color(false);
        let history = DefaultHistory::new();
        assert!(h.hint("FOOBAR ", 7, &Context::new(&history)).is_none());
    }

    #[test]
    fn hint_none_when_cursor_not_at_end() {
        let h = EmberHelper::with_color(false);
        let history = DefaultHistory::new();
        assert!(h.hint("SET key", 3, &Context::new(&history)).is_none());
    }

    #[test]
    fn complete_subcommand_case_insensitive() {
        let h = EmberHelper::with_color(false);
        let history = DefaultHistory::new();
        let (start, pairs) = h
            .complete("cluster add", 11, &Context::new(&history))
            .unwrap();
        assert_eq!(start, 8);
        let displays: Vec<&str> = pairs.iter().map(|p| p.display.as_str()).collect();
        assert_eq!(displays, vec!["ADDSLOTS", "ADDSLOTSRANGE"]);
    }

    #[test]
    fn complete_and_highlight_protocol_derived_proto_and_vector_commands() {
        let h = EmberHelper::with_color(true);
        let history = DefaultHistory::new();

        let (start, pairs) = h.complete("proto.g", 7, &Context::new(&history)).unwrap();
        assert_eq!(start, 0);
        let displays: Vec<&str> = pairs.iter().map(|p| p.display.as_str()).collect();
        assert_eq!(displays, vec!["PROTO.GET", "PROTO.GETFIELD"]);

        let (start, vpairs) = h.complete("vsi", 3, &Context::new(&history)).unwrap();
        assert_eq!(start, 0);
        assert_eq!(vpairs.len(), 1);
        assert_eq!(vpairs[0].display, "VSIM");

        assert!(h.highlight("PROTO.SET k T d", 0).contains(BOLD_CYAN));
        assert!(h.highlight("VADD vec e 1 2", 0).contains(BOLD_CYAN));
    }

    #[test]
    fn repl_rejects_streaming_commands_without_desynchronizing_connection() {
        assert_eq!(
            unsupported_repl_streaming_cmd(&["SUBSCRIBE".into(), "news".into()]),
            Some("SUBSCRIBE")
        );
        assert_eq!(
            unsupported_repl_streaming_cmd(&["psubscribe".into(), "u:*".into()]),
            Some("PSUBSCRIBE")
        );
        assert_eq!(
            unsupported_repl_streaming_cmd(&["Monitor".into()]),
            Some("MONITOR")
        );
        assert_eq!(
            unsupported_repl_streaming_cmd(&["PUBLISH".into(), "news".into(), "hi".into()]),
            None
        );
        assert_eq!(
            unsupported_repl_streaming_cmd(&["PUBSUB".into(), "CHANNELS".into()]),
            None
        );
        assert_eq!(unsupported_repl_streaming_cmd(&[]), None);

        // Verify streaming commands are rejected locally without writing to the
        // wire, leaving subsequent request/response commands in sync.
        let rt = tokio::runtime::Runtime::new().unwrap();
        let (port, server) = rt.block_on(async {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let port = listener.local_addr().unwrap().port();
            let server = tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = [0u8; 256];
                let n = sock.read(&mut buf).await.unwrap();
                let received = String::from_utf8_lossy(&buf[..n]).into_owned();
                sock.write_all(b"+PONG\r\n").await.unwrap();
                received
            });
            (port, server)
        });

        let conn = rt
            .block_on(ember_client::Client::connect("127.0.0.1", port))
            .unwrap();
        let mut session = ReplSession {
            host: "127.0.0.1",
            port,
            conn,
            reconnect_auth: None,
            reconnect_cfg: connect::client_config(None),
        };

        assert!(session.send_or_reconnect(&rt, &["SUBSCRIBE".into(), "ch".into()]));
        assert!(session.send_or_reconnect(&rt, &["PSUBSCRIBE".into(), "ch:*".into()]));
        assert!(session.send_or_reconnect(&rt, &["MONITOR".into()]));
        assert!(session.send_or_reconnect(&rt, &["PING".into()]));

        rt.block_on(session.conn.disconnect());
        let received = rt.block_on(server).unwrap();
        assert_eq!(received, "*1\r\n$4\r\nPING\r\n");
    }
}
