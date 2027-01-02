//! Pure presentation: relative time, HTML escaping, page and table rendering.

use crate::direct::SessionInfo;
use crate::model::Host;
use std::fmt::Write as _;

const PAGE: &str = include_str!("page.html");
const BODY_MARKER: &str = "<!--BODY-->";

/// Remove leading terminal-font decorations for browser display. Private-use
/// glyphs have no portable appearance without the terminal's icon font.
/// Only an initial run of icons and its separating whitespace is removed;
/// ordinary titles and everything after the first text character stay intact.
pub fn browser_title(title: &str) -> &str {
    let is_icon = |c| matches!(c, '\u{e000}'..='\u{f8ff}' | '\u{f0000}'..='\u{ffffd}' | '\u{100000}'..='\u{10fffd}');
    let start = title.trim_start();
    if start.starts_with(is_icon) {
        start.trim_start_matches(|c: char| is_icon(c) || c.is_whitespace())
    } else {
        title
    }
}

/// Escape text for use in HTML element content and double-quoted attributes.
pub fn escape_html(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for c in s.chars() {
        match c {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            c => out.push(c),
        }
    }
    out
}

/// Percent-encode everything but unreserved characters, for use as a path segment.
pub fn encode_segment(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.' | b'~') {
            out.push(char::from(b));
        } else {
            let _ = write!(out, "%{b:02X}");
        }
    }
    out
}

/// "5m ago" style age of `started_ms` as seen at `now_ms`.
pub fn relative_time(started_ms: i64, now_ms: i64) -> String {
    let secs = now_ms.saturating_sub(started_ms) / 1000;
    match secs {
        i64::MIN..=9 => "just now".to_string(),
        10..=59 => format!("{secs}s ago"),
        60..=3599 => format!("{}m ago", secs / 60),
        3600..=86399 => format!("{}h ago", secs / 3600),
        _ => format!("{}d ago", secs / 86400),
    }
}

fn started_label(host: &Host, now_ms: i64) -> String {
    host.started_at
        .map_or_else(|| "unknown".to_string(), |t| relative_time(t, now_ms))
}

/// Status of a host, most attention-worthy first.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Status {
    InputRequired,
    Busy,
    Idle,
}

impl Status {
    pub fn of(host: &Host) -> Self {
        if host.input_required {
            Self::InputRequired
        } else if host.busy {
            Self::Busy
        } else {
            Self::Idle
        }
    }

    pub fn label(self) -> &'static str {
        match self {
            Self::InputRequired => "input required",
            Self::Busy => "busy",
            Self::Idle => "idle",
        }
    }

    fn class(self) -> &'static str {
        match self {
            Self::InputRequired => "input",
            Self::Busy => "busy",
            Self::Idle => "idle",
        }
    }
}

fn render_card(host: &Host, now_ms: i64) -> String {
    let title = browser_title(host.display_name());
    let name = if title.is_empty() {
        host.unnamed_display_name()
    } else {
        title
    };
    let status = Status::of(host);
    let id = encode_segment(&host.instance_id);
    let mut meta = Vec::new();
    if !host.cwd.is_empty() {
        meta.push(repo_label(&host.cwd));
    }
    if let Some(model) = host.model_label() {
        meta.push(escape_html(&model));
    }
    meta.push(format!(
        "{} participant{}",
        host.participants,
        if host.participants == 1 { "" } else { "s" }
    ));
    meta.push(format!("started {}", started_label(host, now_ms)));
    let link = |kind: &str| {
        format!(
            "<a class=\"{kind}\" href=\"/go/{id}/{kind}\" target=\"_blank\" \
             rel=\"noopener noreferrer\">{kind}</a>"
        )
    };
    // Resuming needs both a pid to stop and a session id to reopen; omp
    // reports both once the session exists, but a card without them can't
    // offer a resume that would actually work.
    let resume = if host.pid.is_some() && !host.session_id.is_empty() {
        format!("<button type=\"button\" class=\"resume\" data-id=\"{id}\">resume</button>")
    } else {
        String::new()
    };
    // Switching to Direct restarts the process too, so it needs the same pid and
    // session id, and it must not interrupt a turn: only an idle session offers it.
    let direct = if host.pid.is_some() && !host.session_id.is_empty() {
        let blocked = if status == Status::Idle {
            ""
        } else {
            " disabled title=\"Busy: wait until the session is idle\""
        };
        format!(
            "<button type=\"button\" class=\"to-direct\" data-id=\"{id}\"{blocked}>direct</button>"
        )
    } else {
        String::new()
    };
    format!(
        "<article class=\"card {class}\">\n\
         <header><h2 title=\"{cwd}\">{name}</h2><span class=\"badge {class}\">{label}</span></header>\n\
         <p class=\"meta\">{meta}</p>\n\
         <p class=\"links\">{view}{control}{resume}{direct}<button type=\"button\" class=\"stop\" \
         data-id=\"{id}\">close</button></p>\n\
         </article>\n",
        class = status.class(),
        name = escape_html(name),
        label = status.label(),
        cwd = escape_html(&host.cwd),
        meta = meta.join(" &middot; "),
        view = link("view"),
        control = link("control"),
    )
}

/// Last two path components, the way a repository is usually named.
fn short_path(path: &str) -> String {
    let parts: Vec<&str> = path
        .split(['\\', '/'])
        .filter(|part| !part.is_empty())
        .collect();
    let start = parts.len().saturating_sub(2);
    if parts.is_empty() {
        path.to_string()
    } else {
        parts[start..].join("/")
    }
}

/// The repository a card runs in, set apart from the rest of the meta line.
fn repo_label(path: &str) -> String {
    format!(
        "<span class=\"repo\">{}</span>",
        escape_html(&short_path(path))
    )
}

/// A Direct child. Same layout as a Collab card, so the two read as one list:
/// `chat` opens the page, `collab` hands the omp session to a Collab process.
fn render_direct_card(session: &SessionInfo) -> String {
    let (class, label) = if !session.alive {
        ("idle", "ended")
    } else if !session.ready {
        ("busy", "starting")
    } else if session.busy {
        ("busy", "busy")
    } else {
        ("idle", "idle")
    };
    let id = encode_segment(&session.id);
    let title = session.name.as_deref().map_or("", browser_title);
    let name = if title.is_empty() {
        short_path(&session.path)
    } else {
        title.to_string()
    };
    let mut meta = vec![
        repo_label(&session.path),
        escape_html(session.model.as_deref().unwrap_or("omp default")),
    ];
    meta.push("direct".to_string());
    if let Some(error) = &session.error {
        meta.push(escape_html(error));
    }
    let switch_blocker = if !session.alive || !session.ready {
        Some("Session is not running")
    } else if session.busy {
        Some("Busy: wait until the session is idle")
    } else if session.session_id.is_none() {
        Some("The omp session id is not known yet")
    } else {
        None
    };
    let collab = match switch_blocker {
        None => {
            format!("<button type=\"button\" class=\"to-collab\" data-id=\"{id}\">collab</button>")
        }
        Some(why) => format!(
            "<button type=\"button\" class=\"to-collab\" data-id=\"{id}\" disabled \
             title=\"{why}\">collab</button>"
        ),
    };
    let chat = if session.alive {
        format!(
            "<a class=\"control\" href=\"/direct/{id}\" target=\"_blank\" \
             rel=\"noopener noreferrer\">chat</a>"
        )
    } else {
        String::new()
    };
    format!(
        "<article class=\"card {class}\">\n\
         <header><h2 title=\"{path}\">{name}</h2><span class=\"badge {class}\">{label}</span></header>\n\
         <p class=\"meta\">{meta}</p>\n\
         <p class=\"links\">{chat}{collab}<button type=\"button\" class=\"direct-close\" \
         data-id=\"{id}\" data-alive=\"{alive}\">{close}</button></p>\n\
         </article>\n",
        path = escape_html(&session.path),
        name = escape_html(&name),
        meta = meta.join(" &middot; "),
        alive = session.alive,
        close = if session.alive { "close" } else { "dismiss" },
    )
}

fn wrap(body: &str) -> String {
    PAGE.replace(BODY_MARKER, body)
}

/// The dashboard page: every session the deck can act on, whichever way it is
/// connected. Direct children first, then the Collab hosts `omp` lists.
pub fn render_page(hosts: &[Host], directs: &[SessionInfo], now_ms: i64) -> String {
    if hosts.is_empty() && directs.is_empty() {
        return wrap(
            "<div class=\"note\"><p><strong>no live omp sessions</strong></p>\n\
             <p>Start an interactive <code>omp</code>. To have sessions show up here without \
             typing /collab, run <code>omp config set collab.autoStart control</code>.</p></div>\n",
        );
    }
    let mut body = String::from("<main class=\"grid\">\n");
    for session in directs {
        body.push_str(&render_direct_card(session));
    }
    for host in hosts {
        body.push_str(&render_card(host, now_ms));
    }
    body.push_str("</main>\n");
    wrap(&body)
}

/// The dashboard page when the host list could not be fetched.
pub fn render_error(message: &str, directs: &[SessionInfo]) -> String {
    let mut body = format!(
        "<div class=\"error\"><strong>could not list omp sessions</strong>\n<pre>{}</pre></div>\n",
        escape_html(message)
    );
    if !directs.is_empty() {
        body.push_str("<main class=\"grid\">\n");
        for session in directs {
            body.push_str(&render_direct_card(session));
        }
        body.push_str("</main>\n");
    }
    wrap(&body)
}

/// Plain-text table for `omp-deck list`.
pub fn render_table(hosts: &[Host], now_ms: i64) -> String {
    if hosts.is_empty() {
        return "no live omp sessions\n".to_string();
    }
    let header = ["NAME", "STATUS", "PARTICIPANTS", "STARTED", "MODEL", "CWD"];
    let mut rows: Vec<[String; 6]> = vec![header.map(String::from)];
    for h in hosts {
        rows.push([
            h.display_name().to_string(),
            Status::of(h).label().to_string(),
            h.participants.to_string(),
            started_label(h, now_ms),
            h.model_label().unwrap_or_default(),
            h.cwd.clone(),
        ]);
    }
    let mut widths = [0usize; 6];
    for row in &rows {
        for (w, cell) in widths.iter_mut().zip(row) {
            *w = (*w).max(cell.chars().count());
        }
    }
    let mut out = String::new();
    for row in &rows {
        let line: Vec<String> = row
            .iter()
            .zip(widths)
            .map(|(cell, w)| format!("{cell:<w$}"))
            .collect();
        out.push_str(line.join("  ").trim_end());
        out.push('\n');
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::model::parse_hosts;

    const FIXTURE: &str = include_str!("../tests/fixtures/hosts.json");
    const NOW: i64 = 1_700_000_000_000 + 5 * 60_000;

    const AFFECTED_TITLES: [(&str, &str); 4] = [
        (
            "\u{f0093} RSRCH: Investigate magi.toml merge approval config",
            "RSRCH: Investigate magi.toml merge approval config",
        ),
        (
            "\u{f0199} ATTMPT: Investigate task 0bd5 attempt growth",
            "ATTMPT: Investigate task 0bd5 attempt growth",
        ),
        (
            "\u{f0668} FLAKY: Fix flaky CI tests at root",
            "FLAKY: Fix flaky CI tests at root",
        ),
        (
            "\u{f04c1} SPLIT: Separate magi web serve run for restart",
            "SPLIT: Separate magi web serve run for restart",
        ),
    ];

    #[test]
    fn browser_title_strips_only_leading_private_use_decorations() {
        for (raw, expected) in AFFECTED_TITLES {
            assert_eq!(browser_title(raw), expected);
        }
        for icon in [
            '\u{e000}',
            '\u{e6ae}',
            '\u{f407}',
            '\u{f8ff}',
            '\u{f0000}',
            '\u{ffffd}',
            '\u{100000}',
            '\u{10fffd}',
        ] {
            assert_eq!(
                browser_title(&format!("  {icon}\t{icon}  日本語  🧪 ")),
                "日本語  🧪 "
            );
            assert_eq!(browser_title(&format!("{icon} ")), "");
        }
        for text in [
            "",
            " ",
            "  plain  text  ",
            "Add beat-synchronized workout choreography",
            "日本語",
            "🧪 Test",
            "↔ Split",
            "✈\u{fe0f} flight",
            "a\u{200d}b",
            "a\t b",
            "Body \u{f0093}",
            "\u{d7ff} before",
            "\u{f900} after",
            "\u{effff} before supplementary private use",
            "\u{ffffe} noncharacter",
            "\u{fffff} noncharacter",
            "\u{10fffe} noncharacter",
            "\u{10ffff} noncharacter",
            "<>&\"'",
        ] {
            assert_eq!(browser_title(text), text);
            // Separator whitespace is removed only after an icon prefix.
            assert_eq!(
                browser_title(&format!("\u{f0093} {text}")),
                text.trim_start()
            );
        }
    }

    #[test]
    fn cards_use_browser_titles_and_table_keeps_terminal_icons() {
        let mut host = parse_hosts(FIXTURE).unwrap().remove(0);
        for (raw, expected) in AFFECTED_TITLES.into_iter().chain([
            ("plain 日本語 🧪", "plain 日本語 🧪"),
            ("\u{e6ae} <script>&\"' \u{f407}", "<script>&\"' \u{f407}"),
        ]) {
            host.session_name = Some(raw.into());
            let html = render_card(&host, NOW);
            assert!(html.contains(&format!(">{}</h2>", escape_html(expected))));
            assert_eq!(host.display_name(), raw);
            assert!(render_table(std::slice::from_ref(&host), NOW).contains(raw));
        }
        host.session_name = Some("\u{f0093} \u{f0199} ".into());
        host.cwd = "/work/project".into();
        assert!(render_card(&host, NOW).contains(">project</h2>"));
        host.cwd.clear();
        assert!(render_card(&host, NOW).contains(&format!(">{}</h2>", host.instance_id)));
    }

    #[test]
    fn resume_options_use_browser_titles_as_text() {
        assert!(PAGE.contains("opt(s.sessionId, s.displayTitle || s.title)"));
        assert!(PAGE.contains("o.textContent = text"));
    }

    #[test]
    fn relative_time_buckets() {
        assert_eq!(relative_time(1000, 1000), "just now");
        assert_eq!(relative_time(2000, 1000), "just now");
        assert_eq!(relative_time(0, 30_000), "30s ago");
        assert_eq!(relative_time(0, 5 * 60_000), "5m ago");
        assert_eq!(relative_time(0, 3 * 3_600_000), "3h ago");
        assert_eq!(relative_time(0, 2 * 86_400_000), "2d ago");
    }

    #[test]
    fn escapes_special_characters() {
        assert_eq!(
            escape_html(r#"<a href="x">&'"#),
            "&lt;a href=&quot;x&quot;&gt;&amp;&#39;"
        );
    }

    #[test]
    fn encodes_path_segments() {
        assert_eq!(encode_segment("a-b_c.d"), "a-b_c.d");
        assert_eq!(encode_segment("a/b c"), "a%2Fb%20c");
    }

    #[test]
    fn page_escapes_attacker_influenceable_strings() {
        let html = render_page(&parse_hosts(FIXTURE).unwrap(), &[], NOW);
        assert!(!html.contains("<script>alert(1)"));
        assert!(!html.contains("<b>evil"));
        assert!(html.contains("&lt;script&gt;alert(1)&lt;/script&gt;"));
        assert!(html.contains("C:\\work\\&lt;b&gt;evil"));
    }

    #[test]
    fn page_has_a_card_per_host_with_safe_links() {
        let html = render_page(&parse_hosts(FIXTURE).unwrap(), &[], NOW);
        assert_eq!(html.matches("<article").count(), 2);
        assert!(html.contains("href=\"/go/inst-aaa/view\""));
        assert!(html.contains("href=\"/go/inst-aaa/control\""));
        assert_eq!(html.matches("rel=\"noopener noreferrer\"").count(), 4);
        assert!(html.contains("input required"));
        assert!(html.contains("started 5m ago"));
        assert!(html.contains("anthropic/claude-x"));
        assert!(!html.contains("my.omp.sh"));
    }

    #[test]
    fn card_has_a_resume_button_only_with_a_pid_and_session_id() {
        let hosts = parse_hosts(FIXTURE).unwrap();
        let html = render_page(&hosts, &[], NOW);
        assert_eq!(html.matches("class=\"resume\"").count(), 2);
        assert!(html.contains("class=\"resume\" data-id=\"inst-aaa\""));
        assert!(html.contains("class=\"resume\" data-id=\"inst-bbb\""));

        let mut no_pid = hosts.clone();
        no_pid[0].pid = None;
        assert_eq!(
            render_page(&no_pid, &[], NOW)
                .matches("class=\"resume\"")
                .count(),
            1
        );

        let mut no_session = hosts;
        no_session[0].session_id = String::new();
        assert_eq!(
            render_page(&no_session, &[], NOW)
                .matches("class=\"resume\"")
                .count(),
            1
        );
    }

    #[test]
    fn card_shows_the_repo_and_keeps_the_full_cwd_as_a_tooltip() {
        let html = render_page(&parse_hosts(FIXTURE).unwrap(), &[], NOW);
        assert!(
            html.contains(
                "<h2 title=\"C:\\Users\\yukimemi\\src\\github.com\\yukimemi\\omp-deck\">"
            )
        );
        assert!(html.contains("<p class=\"meta\"><span class=\"repo\">yukimemi/omp-deck</span>"));
    }

    // The match logic runs in the browser and there is no JS test runner, so
    // this only pins that the filter markup and its guards are shipped.
    #[test]
    fn page_has_repo_filter_without_autofocus_and_with_enter_guard() {
        let html = render_page(&[], &[], NOW);
        assert!(html.contains("id=\"ns-filter\""));
        assert!(html.contains("type=\"search\""));
        assert!(!html.contains("autofocus"));
        assert!(html.contains("ev.key === \"Enter\""));
        assert!(html.contains("function matches("));
        assert!(html.contains("No repositories match"));
    }

    #[test]
    fn empty_state_is_not_an_error() {
        let html = render_page(&[], &[], NOW);
        assert!(html.contains("no live omp sessions"));
        assert!(html.contains("omp config set collab.autoStart control"));
        assert!(!html.contains("class=\"error\""));
    }

    #[test]
    fn error_page_escapes_message() {
        let html = render_error("spawn <omp> failed", &[]);
        assert!(html.contains("class=\"error\""));
        assert!(html.contains("spawn &lt;omp&gt; failed"));
        assert!(!html.contains("no live omp sessions"));
    }

    #[test]
    fn error_page_keeps_direct_session_controls() {
        let html = render_error("list failed", &[direct("d-1")]);
        assert!(html.contains("list failed"));
        assert!(html.contains(
            "href=\"/direct/d-1\" target=\"_blank\" rel=\"noopener noreferrer\">chat</a>"
        ));
        assert!(html.contains("class=\"direct-close\" data-id=\"d-1\""));
        assert!(!html.contains("no live omp sessions"));
    }

    #[test]
    fn status_priority() {
        let hosts = parse_hosts(FIXTURE).unwrap();
        assert_eq!(Status::of(&hosts[0]), Status::InputRequired);
        assert_eq!(Status::of(&hosts[1]), Status::Busy);
        let mut h = hosts[1].clone();
        h.busy = false;
        assert_eq!(Status::of(&h), Status::Idle);
    }

    #[test]
    fn table_lists_hosts() {
        let table = render_table(&parse_hosts(FIXTURE).unwrap(), NOW);
        assert_eq!(table.lines().count(), 3);
        assert!(table.lines().next().unwrap().starts_with("NAME"));
        assert!(table.contains("omp-deck"));
        assert_eq!(render_table(&[], NOW), "no live omp sessions\n");
    }

    fn direct(id: &str) -> SessionInfo {
        SessionInfo {
            id: id.into(),
            path: "C:\\src\\yukimemi\\omp-deck".into(),
            name: None,
            session_id: Some("sess-9".into()),
            model: Some("openai/gpt-y".into()),
            alive: true,
            ready: true,
            busy: false,
            error: None,
        }
    }

    #[test]
    fn collab_card_offers_direct_only_while_idle() {
        let hosts = parse_hosts(FIXTURE).unwrap();
        let html = render_page(&hosts, &[], NOW);
        // Both fixture hosts are busy or waiting for input.
        assert_eq!(html.matches("class=\"to-direct\"").count(), 2);
        assert_eq!(
            html.matches("Busy: wait until the session is idle").count(),
            2
        );
        assert_eq!(html.matches("direct</button>").count(), 2);

        let mut idle = hosts.clone();
        for host in &mut idle {
            host.busy = false;
            host.input_required = false;
        }
        let html = render_page(&idle, &[], NOW);
        assert!(html.contains("class=\"to-direct\" data-id=\"inst-aaa\">direct"));
        assert!(!html.contains("Busy: wait"));

        idle[0].pid = None;
        assert_eq!(
            render_page(&idle, &[], NOW)
                .matches("class=\"to-direct\"")
                .count(),
            1,
            "no pid, nothing to stop"
        );
    }

    #[test]
    fn direct_and_collab_sessions_share_one_grid_direct_first() {
        let hosts = parse_hosts(FIXTURE).unwrap();
        let html = render_page(&hosts, &[direct("d-1")], NOW);
        assert_eq!(html.matches("<main class=\"grid\">").count(), 1);
        assert_eq!(html.matches("<article").count(), 3);
        assert!(html.find("/direct/d-1").unwrap() < html.find("/go/inst-aaa/view").unwrap());
        assert!(!html.contains("no live omp sessions"));
        assert!(!html.contains("id=\"direct-list\""));
    }

    #[test]
    fn only_direct_sessions_still_render_a_grid() {
        let html = render_page(&[], &[direct("d-1")], NOW);
        assert!(html.contains("<article"));
        assert!(!html.contains("no live omp sessions"));
    }

    #[test]
    fn direct_card_names_the_session_and_offers_the_collab_switch_when_idle() {
        let mut named = direct("d-1");
        named.name = Some("Fix the <b>thing</b>".into());
        let html = render_page(&[], &[named], NOW);
        assert!(html.contains("Fix the &lt;b&gt;thing&lt;/b&gt;"));
        assert!(!html.contains("<b>thing"));
        assert!(html.contains("href=\"/direct/d-1\""));
        assert!(html.contains("class=\"to-collab\" data-id=\"d-1\">collab"));
        assert!(html.contains("class=\"badge idle\">idle"));
        assert!(html.contains("openai/gpt-y"));

        let unnamed = render_page(&[], &[direct("d-1")], NOW);
        assert!(unnamed.contains(">yukimemi/omp-deck</h2>"));
    }

    #[test]
    fn direct_card_refuses_the_collab_switch_when_it_could_not_work() {
        let mut busy = direct("d-1");
        busy.busy = true;
        let html = render_page(&[], &[busy], NOW);
        assert!(html.contains("class=\"badge busy\">busy"));
        assert!(html.contains("class=\"to-collab\" data-id=\"d-1\" disabled title=\"Busy"));

        let mut unknown = direct("d-1");
        unknown.session_id = None;
        let html = render_page(&[], &[unknown], NOW);
        assert!(html.contains("disabled title=\"The omp session id is not known yet"));

        let mut starting = direct("d-1");
        starting.ready = false;
        let html = render_page(&[], &[starting], NOW);
        assert!(html.contains("class=\"badge busy\">starting"));
        assert!(html.contains("disabled title=\"Session is not running"));
    }

    #[test]
    fn an_ended_direct_session_can_only_be_dismissed() {
        let mut ended = direct("d-1");
        ended.alive = false;
        ended.error = Some("omp exited <1>".into());
        let html = render_page(&[], &[ended], NOW);
        assert!(html.contains("class=\"badge idle\">ended"));
        assert!(!html.contains("href=\"/direct/d-1\""));
        assert!(html.contains("data-alive=\"false\">dismiss"));
        assert!(html.contains("omp exited &lt;1&gt;"));
    }
}
