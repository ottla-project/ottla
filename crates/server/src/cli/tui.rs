//! `ottla tui`: a running server's topics, consumer groups and brokers in the terminal.

use std::time::{Duration, Instant};

use ratatui::Frame;
use ratatui::crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use ratatui::layout::{Constraint, Layout};
use ratatui::style::{Modifier, Style};
use ratatui::text::Line;
use ratatui::widgets::{Block, Cell, Paragraph, Row, Table, TableState};
use serde_json::Value;

use super::{Client, cell, list, seg};

type Columns = &'static [(&'static str, &'static str)];

const TABS: [(&str, Columns); 3] = [
    ("Topics", &[("NAME", "/name"), ("PARTITIONS", "/partitions"), ("REPLICAS", "/replicationFactor"), ("OUT-OF-SYNC", "/outOfSyncReplicas"), ("MESSAGES", "/messages")]),
    ("Groups", &[("GROUP", "/id"), ("TYPE", "/groupType"), ("STATE", "/state"), ("COORDINATOR", "/coordinator")]),
    ("Brokers", &[("ID", "/id"), ("HOST", "/host"), ("PORT", "/port"), ("RACK", "/rack")]),
];
const MESSAGES: Columns = &[("PARTITION", "/partition"), ("OFFSET", "/offset"), ("TIMESTAMP", "/timestamp"), ("KEY", "/key"), ("VALUE", "/value")];
const PARTITIONS: Columns = &[("PARTITION", "/id"), ("LEADER", "/leader"), ("REPLICAS", "/replicas"), ("ISR", "/isr"), ("START", "/startOffset"), ("END", "/endOffset")];
const OFFSETS: Columns = &[("TOPIC", "/topic"), ("PARTITION", "/partition"), ("OFFSET", "/offset"), ("END", "/endOffset"), ("LAG", "/lag")];
/// How many of a topic's latest records are shown.
const LATEST: usize = 50;
const REFRESH: Duration = Duration::from_secs(5);
const KEYS: &str = "Tab view · ↑↓ move · Enter open · p partitions · / filter · r refresh · c cluster · Esc back · q quit";

#[derive(Default)]
struct Page {
    title: String,
    columns: Columns,
    rows: Vec<Value>,
    selected: usize,
}

/// What a key asks to be fetched.
#[derive(Debug, PartialEq)]
enum Ask {
    Nothing,
    Quit,
    List,
    /// A topic's latest records, or a group's offsets.
    Open(String),
    Partitions(String),
}

#[derive(Default)]
struct App {
    cluster: String,
    clusters: Vec<String>,
    tab: usize,
    page: Page,
    /// Over the list while something is open.
    detail: Option<Page>,
    filter: String,
    typing: bool,
    status: String,
}

impl App {
    /// The list's rows the filter lets through.
    fn shown(&self) -> Vec<&Value> {
        let q = self.filter.to_lowercase();
        let name = self.page.columns.first().map_or("", |c| c.1);
        self.page.rows.iter().filter(|r| q.is_empty() || r.pointer(name).map(cell).is_some_and(|n| n.to_lowercase().contains(&q))).collect()
    }

    fn selected_name(&self) -> Option<String> {
        let name = self.page.columns.first()?.1;
        self.shown().get(self.page.selected)?.pointer(name).map(cell)
    }

    fn step(&mut self, by: isize) {
        let len = self.detail.as_ref().map_or_else(|| self.shown().len(), |d| d.rows.len());
        let page = self.detail.as_mut().unwrap_or(&mut self.page);
        page.selected = page.selected.saturating_add_signed(by).min(len.saturating_sub(1));
    }

    fn key(&mut self, code: KeyCode) -> Ask {
        if self.typing {
            match code {
                KeyCode::Char(c) => self.filter.push(c),
                KeyCode::Backspace => drop(self.filter.pop()),
                KeyCode::Esc => (self.filter.clear(), self.typing = false).1,
                KeyCode::Enter => self.typing = false,
                _ => {}
            }
            self.page.selected = 0;
            return Ask::Nothing;
        }
        match code {
            KeyCode::Char('q') => return Ask::Quit,
            KeyCode::Esc if self.detail.is_some() => self.detail = None,
            KeyCode::Esc => self.filter.clear(),
            KeyCode::Down | KeyCode::Char('j') => self.step(1),
            KeyCode::Up | KeyCode::Char('k') => self.step(-1),
            KeyCode::PageDown => self.step(20),
            KeyCode::PageUp => self.step(-20),
            KeyCode::Home | KeyCode::Char('g') => self.step(isize::MIN),
            KeyCode::End | KeyCode::Char('G') => self.step(isize::MAX),
            KeyCode::Char('/') if self.detail.is_none() => self.typing = true,
            KeyCode::Tab | KeyCode::Char('1'..='3') => {
                self.tab = match code {
                    KeyCode::Char(c) => c as usize - '1' as usize,
                    _ => (self.tab + 1) % TABS.len(),
                };
                (self.detail, self.filter) = (None, String::new());
                return Ask::List;
            }
            KeyCode::Char('c') if self.clusters.len() > 1 => {
                let at = self.clusters.iter().position(|c| *c == self.cluster).unwrap_or(0);
                self.cluster = self.clusters[(at + 1) % self.clusters.len()].clone();
                self.detail = None;
                return Ask::List;
            }
            KeyCode::Char('r') if self.detail.is_none() => return Ask::List,
            KeyCode::Enter | KeyCode::Char('r' | 'p') if self.tab < 2 => {
                // Of what is open, or else of the selected row.
                let open = self.detail.as_ref().map(|d| d.title.split(' ').next().unwrap_or_default().to_string());
                let Some(name) = open.or_else(|| self.selected_name()) else { return Ask::Nothing };
                return if code == KeyCode::Char('p') && self.tab == 0 { Ask::Partitions(name) } else { Ask::Open(name) };
            }
            _ => {}
        }
        Ask::Nothing
    }

    fn draw(&self, f: &mut Frame) {
        let [head, body, foot] = Layout::vertical([Constraint::Length(1), Constraint::Min(1), Constraint::Length(1)]).areas(f.area());
        let tabs = TABS.iter().enumerate().map(|(i, t)| if i == self.tab { format!("[{}]", t.0) } else { format!(" {} ", t.0) }).collect::<String>();
        f.render_widget(Paragraph::new(format!("ottla · {} · {tabs}", self.cluster)).style(Style::new().add_modifier(Modifier::BOLD)), head);

        let (page, rows): (&Page, Vec<&Value>) = match &self.detail {
            Some(d) => (d, d.rows.iter().collect()),
            None => (&self.page, self.shown()),
        };
        let cells: Vec<Vec<String>> = rows.iter().map(|r| page.columns.iter().map(|(_, p)| r.pointer(p).map_or_else(|| "-".into(), cell)).collect()).collect();
        // Each column as wide as its widest cell; the last takes what is left.
        let widths: Vec<Constraint> = page
            .columns
            .iter()
            .enumerate()
            .map(|(i, (h, _))| {
                let widest = cells.iter().map(|c| c[i].chars().count()).max().unwrap_or(0).max(h.chars().count());
                if i + 1 == page.columns.len() { Constraint::Min(widest.min(20) as u16) } else { Constraint::Length(widest.min(60) as u16) }
            })
            .collect();
        let header = Row::new(page.columns.iter().map(|(h, _)| Cell::from(*h))).style(Style::new().add_modifier(Modifier::DIM));
        let filter = if self.detail.is_none() && (self.typing || !self.filter.is_empty()) { format!(" · /{}{}", self.filter, if self.typing { "_" } else { "" }) } else { String::new() };
        let table = Table::new(cells.into_iter().map(Row::new), widths)
            .header(header)
            .column_spacing(2)
            .row_highlight_style(Style::new().add_modifier(Modifier::REVERSED))
            .block(Block::bordered().title(format!(" {} ({}){filter} ", page.title, rows.len())));
        f.render_stateful_widget(table, body, &mut TableState::new().with_selected(if rows.is_empty() { None } else { Some(page.selected) }));
        f.render_widget(Line::from(if self.status.is_empty() { KEYS } else { self.status.as_str() }), foot);
    }
}

/// The records of a server-sent stream that ends by itself.
fn records(sse: &str) -> Result<Vec<Value>, String> {
    let (mut event, mut out) = ("", vec![]);
    for line in sse.lines() {
        if let Some(name) = line.strip_prefix("event: ") {
            event = name;
        } else if let Some(data) = line.strip_prefix("data: ") {
            let v: Value = serde_json::from_str(data).unwrap_or_default();
            match event {
                "message" => out.push(v),
                "error" => return Err(cell(&v["error"])),
                _ => {}
            }
        }
    }
    Ok(out)
}

async fn fetch(c: &Client, app: &mut App, ask: Ask) -> anyhow::Result<()> {
    let at = format!("/clusters/{}", seg(&app.cluster));
    let get = async |path: String| c.call("GET", &path, None).await;
    match ask {
        Ask::Nothing | Ask::Quit => {}
        Ask::List => {
            let v = match app.tab {
                0 => get(format!("{at}/topics?size=1000")).await?,
                1 => get(format!("{at}/groups")).await?,
                _ => get(at).await?["brokers"].take(),
            };
            let selected = app.page.selected;
            app.page = Page { title: TABS[app.tab].0.into(), columns: TABS[app.tab].1, rows: list(&v).to_vec(), selected: 0 };
            app.page.selected = selected.min(app.shown().len().saturating_sub(1));
        }
        Ask::Open(name) if app.tab == 0 => {
            let r = c.request("GET", &format!("{at}/topics/{}/messages", seg(&name)))?.query(&[("mode", "backward"), ("limit", &LATEST.to_string())]);
            let rows = records(&c.send(r).await?.text().await?).map_err(anyhow::Error::msg)?;
            app.detail = Some(Page { title: format!("{name} · latest records"), columns: MESSAGES, rows, selected: 0 });
        }
        Ask::Open(name) => {
            let v = get(format!("{at}/groups/{}", seg(&name))).await?;
            app.detail = Some(Page { title: format!("{name} · {} · offsets", cell(&v["state"])), columns: OFFSETS, rows: list(&v["offsets"]).to_vec(), selected: 0 });
        }
        Ask::Partitions(name) => {
            let v = get(format!("{at}/topics/{}", seg(&name))).await?;
            app.detail = Some(Page { title: format!("{name} · partitions"), columns: PARTITIONS, rows: list(&v["partitions"]).to_vec(), selected: 0 });
        }
    }
    Ok(())
}

pub async fn run(c: Client, cluster: Option<String>) -> anyhow::Result<()> {
    let clusters: Vec<String> = list(&c.call("GET", "/clusters", None).await?).iter().map(|x| cell(&x["name"])).collect();
    let cluster = cluster.or_else(|| c.ctx.cluster.clone()).or_else(|| clusters.first().cloned()).ok_or_else(|| anyhow::anyhow!("the server has no clusters"))?;
    let mut app = App { cluster, clusters, ..App::default() };
    fetch(&c, &mut app, Ask::List).await?;
    let mut terminal = ratatui::try_init()?;
    let mut loaded = Instant::now();
    let result = loop {
        if let Err(e) = terminal.draw(|f| app.draw(f)) {
            break Err(e.into());
        }
        // The list refreshes by itself while nothing is open or being typed.
        let mut ask = Ask::Nothing;
        match event::poll(Duration::from_millis(200)) {
            Ok(true) => match event::read() {
                Ok(Event::Key(k)) if k.kind == KeyEventKind::Press => ask = if k.modifiers.contains(KeyModifiers::CONTROL) && k.code == KeyCode::Char('c') { Ask::Quit } else { app.key(k.code) },
                Ok(_) => {}
                Err(e) => break Err(e.into()),
            },
            Ok(false) if app.detail.is_none() && !app.typing && loaded.elapsed() >= REFRESH => ask = Ask::List,
            Ok(false) => {}
            Err(e) => break Err(e.into()),
        }
        if ask == Ask::Quit {
            break Ok(());
        }
        if ask != Ask::Nothing {
            loaded = Instant::now();
            // A failure is shown where the keys are, until the next thing works.
            app.status = fetch(&c, &mut app, ask).await.err().map(|e| format!("error: {e}")).unwrap_or_default();
        }
    };
    ratatui::restore();
    result
}

#[cfg(test)]
mod tests {
    use ratatui::Terminal;
    use ratatui::backend::TestBackend;
    use serde_json::json;

    use super::*;

    fn screen(app: &App) -> Vec<String> {
        let mut t = Terminal::new(TestBackend::new(72, 8)).unwrap();
        t.draw(|f| app.draw(f)).unwrap();
        let b = t.backend().buffer().clone();
        (0..b.area.height).map(|y| (0..b.area.width).map(|x| b[(x, y)].symbol()).collect::<String>().trim_end().to_string()).collect()
    }

    fn topics() -> App {
        let rows = vec![
            json!({ "name": "orders", "partitions": 3, "replicationFactor": 1, "outOfSyncReplicas": 0, "messages": 42 }),
            json!({ "name": "payments", "partitions": 1, "replicationFactor": 1, "outOfSyncReplicas": 0, "messages": 7 }),
        ];
        App { cluster: "local".into(), clusters: vec!["local".into(), "prod".into()], page: Page { title: "Topics".into(), columns: TABS[0].1, rows, selected: 0 }, ..App::default() }
    }

    #[test]
    fn draws_the_list_and_filters_it() {
        let mut app = topics();
        let s = screen(&app);
        assert_eq!(s[0], "ottla · local · [Topics] Groups  Brokers");
        assert!(s[1].starts_with("┌ Topics (2) ") && s[2].contains("NAME") && s[2].contains("OUT-OF-SYNC"), "{s:?}");
        assert!(s[3].contains("orders") && s[3].contains("42") && s[4].contains("payments"), "{s:?}");
        assert!(s[7].starts_with("Tab view"));

        for k in [KeyCode::Char('/'), KeyCode::Char('P'), KeyCode::Char('a'), KeyCode::Char('y')] {
            assert_eq!(app.key(k), Ask::Nothing);
        }
        let s = screen(&app);
        assert!(s[1].starts_with("┌ Topics (1) · /Pay_ ") && s[3].contains("payments"), "{s:?}");
        assert_eq!((app.key(KeyCode::Enter), app.key(KeyCode::Enter)), (Ask::Nothing, Ask::Open("payments".into())));
        assert_eq!(app.key(KeyCode::Char('p')), Ask::Partitions("payments".into()));
    }

    #[test]
    fn keys_move_open_and_go_back() {
        let mut app = topics();
        app.key(KeyCode::Down);
        app.key(KeyCode::Down);
        assert_eq!((app.page.selected, app.selected_name().as_deref()), (1, Some("payments")));
        app.key(KeyCode::Char('g'));
        assert_eq!(app.page.selected, 0);

        app.detail = Some(Page {
            title: "orders · latest records".into(),
            columns: MESSAGES,
            rows: vec![json!({ "partition": 0, "offset": 9, "timestamp": 1, "key": "k", "value": "{\"id\":1}" })],
            selected: 0,
        });
        let s = screen(&app);
        assert!(s[1].starts_with("┌ orders · latest records (1) ") && s[3].contains(r#"{"id":1}"#), "{s:?}");
        // r and p act on what is open, not on the row under it.
        assert_eq!((app.key(KeyCode::Char('r')), app.key(KeyCode::Char('p'))), (Ask::Open("orders".into()), Ask::Partitions("orders".into())));
        assert_eq!(app.key(KeyCode::Esc), Ask::Nothing);
        assert!(app.detail.is_none());

        assert_eq!((app.key(KeyCode::Char('2')), app.tab), (Ask::List, 1));
        assert_eq!((app.key(KeyCode::Tab), app.tab, app.key(KeyCode::Enter)), (Ask::List, 2, Ask::Nothing));
        assert_eq!((app.key(KeyCode::Char('c')), app.cluster.as_str()), (Ask::List, "prod"));
        assert_eq!(app.key(KeyCode::Char('q')), Ask::Quit);
    }

    #[test]
    fn reads_records_out_of_a_stream() {
        let sse = "event: message\ndata: {\"offset\":1}\n\nevent: progress\ndata: {}\n\nevent: message\ndata: {\"offset\":2}\n\nevent: done\ndata: {}\n";
        assert_eq!(records(sse).unwrap(), [json!({ "offset": 1 }), json!({ "offset": 2 })]);
        assert_eq!(records("event: error\ndata: {\"error\":\"no such topic\"}\n").unwrap_err(), "no such topic");
    }
}
