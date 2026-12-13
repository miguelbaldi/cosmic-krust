# KRust → libcosmic UI rewrite — implementation plan

## Context

`krust` (`~/Development/rust/krust`, ~11.1k LOC) is a Kafka desktop client on GTK4/libadwaita/Relm4.
Goal: rewrite its UI on libcosmic in `~/Development/rust/cosmic-krust` (currently a fresh
pop-os/cosmic-app-template skeleton, no commits, libcosmic pinned to git `6486379cd` = the local
checkout at `~/Development/rust/libcosmic`), preserving all features and UX as much as possible,
allowing COSMIC-standard deviations. The backend (rdkafka/SQLite/settings/argon2) is UI-free
except three static relm4 `MessageBroker`s and is reused; the entire `component/*` Relm4 layer is
rebuilt on libcosmic/iced widgets.

Investigation findings (verified this session):

- Backend purity: `config.rs`, `encryption.rs`, `backend/{settings,repository,kafka,worker}.rs`
  have zero GTK imports. Coupling to remove: `TASK_MANAGER_BROKER` progress sends
  (kafka.rs, repository.rs `find_messages_paged`, worker.rs), `MESSAGES_PAGE_BROKER.send(
  RefreshTopicTab)` (worker.rs:94), and `MessagesSortOrder` enum defined in
  `component/settings_dialog.rs` but used by `backend/settings.rs`.
- rdkafka usage is the blocking API wrapped in `async fn` (BaseConsumer/ThreadedProducer/
  AdminClient); no FutureDriver. Tokio executor already used everywhere → maps cleanly onto
  libcosmic's tokio-based `Task`/subscription system.
- Current UI: single `adw::ApplicationWindow` + `OverlaySplitView` (connections sidebar +
  TaskManager) and a 3-page `gtk::Stack` (Home/Topics/Messages); Topics and Messages pages are
  `adw::TabOverview`+`TabBar`+`TabView` factories (one tab per connection / per `[conn] topic`);
  messages tab = vertical `gtk::Paned` (ColumnView table + viewer + pagination); 6 modal dialogs;
  status bar + task manager popover. Full inventory in Investigation appendix below.
- libcosmic widget coverage (verified in local source): `table` (Single/MultiSelect, categories,
  sorting), `list`, `nav_bar`, `tab_bar`, `dialog`, `popover`, `menu`, `context_menu`, `toaster`,
  `settings` (section/item rows), `spin_button`, `dropdown`, `combo_box`, `text_input`
  (password variant), `color_picker`, `calendar`, `text_editor` + `highlighter` feature
  (syntect-based — replaces sourceview5), `progress_bar`, `tooltip`, `about`, `segmented_button`,
  `header_bar`, `icon`, `scrollable`, `cosmic-config` (CosmicConfigEntry persistence),
  `single-instance`, `xdg-portal` (file dialogs via ashpd).
- Template gaps to fix: `Cargo.toml` description still says GTK4; libcosmic features lack
  `highlighter` (needed for payload syntax highlighting) and `rfd`/`xdg-portal` folder-picker
  decision; `APP_ID` in template app.rs is `dev.mmurphy.Test` placeholder.
- Odd existing behavior, resolved by user decision: SASL password is stored as an Argon2 hash
  and the hash string itself is sent as the SASL password (kafka.rs:233-239); edit dialog
  re-hashes the hash (double-hash). **Decision: store the REAL password** (see Phase 1);
  existing hashed rows stay as-is and need one password re-entry.
- README lists Ctrl+E/N/H/M/, shortcuts that are NOT implemented (only Ctrl+Q exists).
  **Decision: implement all five** via libcosmic menu key binds (Phase 2).
- **Decision: data directory reuse** — the new app keeps
  `directories::ProjectDirs::from("io","miguelbaldi","KRust").data_local_dir()`
  (`~/.local/share/KRust`) so existing connections/caches/favourites/settings carry over.
  Only the COSMIC app id becomes `dev.baldi.KRust` (justfile `appid`), used for
  single-instance/window identity.

## Approach

Seven phases; **every phase ends with `cargo build` green in `cosmic-krust`**. Backend first,
shell second, then screens in dependency order. All paths relative to
`~/Development/rust/cosmic-krust` unless prefixed `krust/`.

### Module layout (target)

```
src/
  main.rs            # entry: tracing, Repository::init, window size, cosmic::app::run
  app.rs             # AppModel: shell (nav bar, sidebar, menus, dialogs, status, tasks)
  i18n.rs            # template, kept
  backend/
    mod.rs  config.rs  settings.rs  repository.rs  kafka.rs  worker.rs   # ported from krust
    tasks.rs         # NEW: Task/TaskVariant/TaskEvent + global broadcast channel
  ui/
    mod.rs  connections.rs  connection_dialog.rs
    topics.rs  create_topic_dialog.rs
    messages.rs  message_viewer.rs  send_dialog.rs  cache_settings_dialog.rs
    cache_manager_dialog.rs  settings_dialog.rs
    status_bar.rs  task_manager.rs  dialogs.rs   # confirm/error builders, pure data
```

`src/lib.rs` is **not** created: single binary crate, modules declared in `main.rs`
(`mod app; mod backend; mod i18n; mod ui;`). krust's `lib.rs` constants move to
`backend/mod.rs` (`DATE_TIME_FORMAT`, `DATE_TIME_WITH_MILLIS_FORMAT`, `VERSION`).

### Decoupling mechanism (replaces the three relm4 `MessageBroker`s)

New `src/backend/tasks.rs`:

```rust
use std::sync::LazyLock;
use tokio::sync::broadcast;
use tokio_util::sync::CancellationToken;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TaskVariant { FetchMessages, SendMessages }

#[derive(Debug, Clone)]
pub struct Task {                       // moved verbatim from krust component/task_manager.rs:260-296
    pub id: String,                     // Uuid::new_v4().to_string()
    pub variant: TaskVariant,
    pub name: Option<String>,
    pub token: Option<CancellationToken>,
}

#[derive(Debug, Clone)]
pub enum TaskEvent {                    // mirrors TaskManagerMsg + RefreshTopicTab
    AddTask(Task),
    Progress { id: String, fraction: f64 },
    RemoveTask { id: String },
    RefreshTopicTab { connection_id: isize, topic_name: String },
}

pub static TASK_EVENTS: LazyLock<broadcast::Sender<TaskEvent>> =
    LazyLock::new(|| broadcast::channel(256).0);

pub fn emit(event: TaskEvent) { let _ = TASK_EVENTS.send(event); }
```

UI subscribes once in `AppModel::subscription`:

```rust
Subscription::run_with_id("task-events", cosmic::iced::stream::channel(64, |mut tx| async move {
    let mut rx = crate::backend::tasks::TASK_EVENTS.subscribe();
    loop {
        match rx.recv().await {
            Ok(event) => { if tx.send(Message::TaskEvent(event)).await.is_err() { break; } }
            Err(broadcast::error::RecvError::Lagged(_)) => continue,
            Err(broadcast::error::RecvError::Closed) => break,
        }
    }
}))
```

`update` handles `Message::TaskEvent`: `AddTask`/`Progress`/`RemoveTask` drive the task-manager
list (same protocol as krust: progress ≥1.0 → done, remove after 2 s delay via
`Task::perform(async { tokio::time::sleep(…), |_| Message::TaskDone(id) })`);
`RefreshTopicTab` refreshes the matching messages tab if open.

### Phase 1 — Cargo + backend port + task decoupling

1. **`Cargo.toml`**:
   - `description` → `"A Kafka desktop client built with Rust and libcosmic."`
   - libcosmic features: keep `about`, `single-instance`, `wgpu`, `xdg-portal`;
     drop `markdown`, `qr_code` (unused). Do **not** add `highlighter` (see Assumptions:
     libcosmic's `widget::text_editor` wrapper is pinned to `highlighter::PlainText` at this
     commit, so the feature buys nothing).
   - Add deps (versions copied from `krust/Cargo.toml`): `tokio-util 0.7.18`,
     `rusqlite 0.39.0` (bundled, hooks), `directories 4.0.1`, `futures 0.3.25`
     (default-features = false), `serde 1.0.228` (derive), `serde_json 1.0.149`
     (preserve_order), `ron 0.8`, `tracing 0.1.44`, `tracing-subscriber 0.3.23` (env-filter),
     `tracing-tree 0.3.0`, `thiserror 2.0.18`, `chrono 0.4.45` (serde), `chrono-tz 0.10.4`
     (filter-by-regex), `strum 0.26.2` (derive), `rdkafka 0.40.0` (cmake-build, gssapi, ssl),
     `csv 1.3.1`, `uuid 1.8.0` (v4, fast-rng, macro-diagnostics), `humansize 2.1.3`,
     `sysinfo 0.31.4`, `fs_extra 1.3.0`, `regex 1.10.6`, `once_cell 1.19.0`,
     `rusqlite_migration 2.5.0`, `humanize-duration 0.0.7`, `rand 0.8.6`, `time 0.3.55`.
   - Do **not** add: `argon2` (SASL decision below), `base64`/`bytes` (unused in krust src),
     `copypasta` (iced clipboard replaces it), all GTK/relm4/sourceview/gdk_wayland deps.
   - Keep `[target.'cfg(target_os = "windows")'.dependencies] sasl2-sys` (openssl-vendored)
     for Windows GSSAPI parity.
   - Keep libcosmic as git dep (Cargo.lock pins `6486379cd` = local checkout); leave the
     commented `[patch]` block for local dev.
2. **Copy backend** (zero GTK coupling, verified): `krust/src/backend/{mod,settings,
   repository,kafka,worker}.rs` → `src/backend/`; `krust/src/config.rs` →
   `src/backend/config.rs` **unchanged** (keeps `ProjectDirs::from("io","miguelbaldi","KRust")`
   → data-dir reuse decision). Move krust `lib.rs` constants (`DATE_TIME_FORMAT`,
   `DATE_TIME_WITH_MILLIS_FORMAT`, `VERSION`) into `backend/mod.rs`; drop `APP_ID` from there
   (COSMIC id lives in `app.rs`).
3. **Move `MessagesSortOrder`** (+ `MESSAGE_COLUMNS`) from `krust/src/component/
   settings_dialog.rs:19-32` into `src/backend/settings.rs`; drop the
   `crate::component::settings_dialog` import at `backend/settings.rs:10-12`.
4. **Task decoupling**: create `src/backend/tasks.rs` (above). Replace the 10 broker call
   sites — `kafka.rs:400,412,691,718,804`, `repository.rs:406`, `worker.rs:134,270,286,297` —
   with `tasks::emit(TaskEvent::…)`; `worker.rs:94`
   (`MESSAGES_PAGE_BROKER.send(MessagesPageMsg::RefreshTopicTab{..})`) →
   `tasks::emit(TaskEvent::RefreshTopicTab{..})`. Delete broker declarations/imports.
5. **SASL real password** (user decision): add `sasl_password: Option<String>` to
   `KrustConnection`, mapped to the existing `saslPassword` column (created by migration 1,
   NULLed by the legacy password migration — no new migration needed). `save_connection`
   persists the real password there; `sasl_password_encrypted` passes through unchanged.
   `kafka.rs` sends `sasl_password.as_ref().or(sasl_password_encrypted.as_ref())` as
   `sasl.password` (legacy fallback = bug-compat for old hash-only rows). Remove the
   `migrate_passwords_to_encrypted()` call from `Repository::init()`; delete
   `krust/src/encryption.rs` (not copied); migrations 1–3 history untouched.
6. **Verification**: `cargo build`, `cargo clippy --all-targets`, `cargo test`
   (murmur2 `KeyPartitioner` unit tests in kafka.rs must pass). Template `app.rs` untouched.

### Phase 2 — App shell

1. **`src/main.rs`**: keep template structure; add tracing init (copy krust `main.rs` filter:
   `HierarchicalLayer` + `EnvFilter` + `with_target("cosmic_krust", Level::TRACE)`; drop the
   GSK_RENDERER block); read `backend::config::State::read()` and apply
   `cosmic::app::Settings::default().size((state.width, state.height)).size_limits(…)`;
   call `backend::repository::Repository::new().init().expect("unable to initialize database")`
   before `cosmic::app::run` (krust `main.rs:95` pattern).
2. **`src/app.rs`** rewrite on the template pattern:
   - `const APP_ID: &str = "dev.baldi.KRust";` (justfile appid; replaces `dev.mmurphy.Test`).
   - `AppModel`: `core`, `nav: nav_bar::Model` (3 pages: Home / Topics / Messages with
     symbolic icons), `key_binds: HashMap<menu::KeyBind, MenuAction>`, `connections:
     Vec<KrustConnection>`, `topics: topics::State`, `messages: messages::State`,
     `dialog: Option<DialogKind>`, `tasks: Vec<TaskState>`, `show_tasks: bool`,
     `status: Option<status_bar::State>`, `settings: Settings`, window size tracking.
   - `MenuAction` enum + `menu::action::MenuAction` impl (template pattern): `About`,
     `Settings`, `AddConnection`, `CacheManager`, `Shortcuts`, `Quit`.
   - `key_binds`: Ctrl+E→Settings, Ctrl+N→AddConnection, Ctrl+H→About, Ctrl+M→CacheManager,
     Ctrl+,→Shortcuts, Ctrl+Q→Quit (README-documented; only Ctrl+Q existed in krust).
   - `header_start`: `menu::bar` with items for all six actions (template pattern).
   - `context_drawer`: About page via `widget::about(&self.about, …)` (template pattern).
   - `dialog()`: renders `self.dialog` variant inside `widget::dialog::Dialog`
     (title/body/control/primary_action/secondary_action/width/height builders).
   - `subscription`: task-events stream (above). Template's `watch_config` + `Config` are
     **removed**; delete `src/config.rs` (cosmic-config unused — settings live in
     `settings.json`, window state in `state.json`).
   - `view()`: `widget::row![ sidebar, main ]`. Sidebar = fixed-width column
     (`Length::Fixed(280)`): "Connections" header + add button, scrollable connection rows
     (Phase 3), task-manager button at bottom. Main = `column![ status_bar, page ]`, page =
     `match self.nav.active_data::<Page>()`. No OverlaySplitView in libcosmic → fixed sidebar
     (deviation; breakpoint collapse is optional polish, not planned).
   - Status bar: inline row (spinner + text + "Took {elapsed}" via `humanize-duration`);
     banner mode = colored container (warning `#ff9900`, error `#e54b4b`) replacing adw::Banner,
     auto-hide after 2 s via `Task::perform` sleep.
   - `on_app_exit`: write `State { width, height, .. }` to state.json (size tracked from
     `on_window_resize` hook).
3. **Verification**: `cargo build && cargo run` — shell renders, nav switches pages, menus and
   all six shortcuts fire, About drawer opens, status bar shows/hides.

### Phase 3 — Connections

1. **`src/ui/connections.rs`** — sidebar rows: custom row widgets in a scrollable column
   (no `widget::list` needed): color swatch (small `container` styled with `conn.color`),
   name text, connect `toggler`, edit icon button (`emblem-system-symbolic`), delete icon
   button (`edit-delete-symbolic`). Toggle on → connect (open the connection's topics tab,
   switch to Topics page); off → disconnect (close its tabs). Delete → confirm dialog →
   `Repository` remove.
2. **`src/ui/connection_dialog.rs`** — `widget::dialog::Dialog` form (settings-style rows):
   Name / Brokers `text_input`; Security `dropdown` (PLAINTEXT / SASL_PLAINTEXT); SASL rows
   (mechanism `dropdown`, username `text_input`, password `text_input` secure variant) shown
   only for SASL_PLAINTEXT — password prefilled with the **real** `sasl_password` (empty when
   only a legacy hash exists → one re-entry); `color_picker` (`ColorPickerModel` +
   `picker_button` + `update(ColorPickerUpdate)` + `get_applied_color`); Timeout `spin_button`
   0–1800 step 10 (<1 → `None`, krust semantics). Save → `Repository` save (synchronous, as
   krust) → refresh sidebar.
3. **Verification**: `cargo build`; manual: add/edit/delete a connection; restart the app —
   it persists in `~/.local/share/KRust/application.db`; a SASL_PLAINTEXT connection with a
   real password authenticates against the test broker.

### Phase 4 — Topics

1. **`src/ui/topics.rs`** — `tab_bar::horizontal(&model)` over a
   `segmented_button::Model<SingleSelect>`; one closable tab per connected connection
   (`closable_set(true)`, tab data = `connection_id`, text = connection name). Tab close
   removes it (pin / per-tab CSS colorization **not ported** — deviations).
2. Per-tab state: search text (live `contains` filter), favourites filter, table model.
   Toolbar: search `text_input`, Favourites `toggler`, Create / Delete / Refresh icon buttons
   (`list-add-symbolic`, `edit-delete-symbolic`, `media-playlist-repeat-symbolic`).
3. **Table**: `widget::table` (`SingleSelect`), item type `TopicRow` implementing
   `ItemInterface` (`get_text`/`get_icon`/`compare`); categories: Favourite (star icon),
   Name (sortable), Partitions (sortable), Cache (text = `FetchMode` display label; not
   sortable). Ordering: favourite-first then name (custom `compare`). `__`-prefixed internal
   topics filtered out. Cache mode renders as **text** + row context menu "Cache settings"
   (readonly dialog) — pre-decided fallback, libcosmic tables cannot render per-cell widgets.
   Favourite toggle via row context menu "Toggle favourite" → `Repository` persist, star icon
   updates. Sort by clicking category headers (`on_category_left_click` → `model.sort`).
4. **Actions**: Create → `create_topic_dialog.rs` (name `text_input`, partitions `spin_button`
   1–1000, replicas 1–50) → async `kafka.create_topic` `Task` → status. Delete → confirm →
   async `kafka.delete_topic`. Refresh → async `kafka.list_topics` → rebuild table.
   Row double-click (`on_item_double_click`) → open the topic's messages tab, switch to
   Messages page. Errors → status banner + disconnect handling (krust `HandleTopicsError`).
5. **Verification**: `cargo build`; manual against test Kafka: create/delete/refresh topics,
   favourite persists across restart, `__` topics hidden, double-click opens messages.

### Phase 5 — Messages core

1. **`src/ui/messages.rs`** — MessagesPage: `tab_bar` over `segmented_button::Model<
   SingleSelect>`; tab data = `(connection_id, topic_name)`, text = `[connection] topic`.
   Per-tab `MessagesTabState`: mode (`MessagesMode::Live` / `Cached { refresh }`),
   `messages: Vec<KrustMessage>`, table model, viewer selection, pagination, search,
   sort, `CancellationToken`, total/max counters, cache timestamp.
2. **Layout**: `column![ toolbar, table, divider, viewer ]` — table `Length::FillPortion(3)`,
   viewer `FillPortion(2)` (krust used a draggable vertical `gtk::Paned`; libcosmic has no
   pane grid → fixed-proportion split, deviation).
3. **Toolbar** (left): Fetch (`media-playlist-start-symbolic`), Stop (cancel token), refresh
   cache, Send messages, Cache settings, Cache `toggler` (Live↔Cached), cache timestamp text,
   Destroy cache (destructive, confirm → `cleanup_messages` → `RefreshTopicTab`).
   (right): search `text_input`, scope `dropdown` (Value/Headers/ValueHeaders), fetch-type
   `dropdown` (Newest/Oldest). Live mode adds: Total counter + refresh + Max-messages/partition
   `spin_button` 1–500000 (default `DEFAULT_MESSAGES_PER_PARTITION = 10000`). Cached mode
   adds pagination row: page input, total/last labels, goto, prev/next, page-size `dropdown`
   (`AVAILABLE_PAGE_SIZES = [1000,2000,5000,7000,10000,20000,50000]`).
4. **Table**: `widget::table` with `MultiSelect`; categories Partition / Offset / Key / Value /
   Timestamp; `get_text`: key truncated to 40 chars, value newlines→spaces (krust semantics).
   Header click → sort: Live mode = client-side re-sort applying `Settings` sort column/order;
   Cached mode = server refetch (`SetCacheOrder`). Row click → open in viewer + toggle
   selection (MultiSelect click-to-toggle; **no rubberband** — deviation). Right-click →
   `item_context` menu (copy/resend items wired in Phase 6).
5. **Viewer** (`src/ui/message_viewer.rs`): `segmented_button` Value/Header. Value: read-only
   `widget::text_editor` (`Content` + filtered `on_action`), monospace; JSON payload detected
   via `serde_json::from_str::<serde_json::Value>` → `to_string_pretty` (no syntax coloring —
   wrapper is PlainText; deviation). Header: table of `KrustHeader` (name/value) + right-click
   Copy → `name: value` lines via `cosmic::iced::clipboard::write`. In-viewer search
   **dropped** (iced text_editor has no search API; main search bar covers payload search —
   deviation).
6. **Fetch pipeline**: Fetch → build `Task { id: uuid, variant: FetchMessages, token }`,
   `tasks::emit(TaskEvent::AddTask(…))`, run `MessagesWorker::get_messages` as a `Task`;
   progress via `TaskEvent::Progress` → task manager + status elapsed. Stop →
   `token.cancel()`. Search: Live = client-side filter of loaded messages (scope applies to
   value/headers); Cached = Enter → server refetch with search+scope. Timestamps: i64 millis →
   `Utc.timestamp_millis_opt` → `America::Sao_Paulo` (chrono-tz hardcoded) → format per
   `Settings.is_full_timestamp`.
7. **Verification**: `cargo build`; manual: live fetch N messages → rows appear; sort both
   modes; paginate (Cached); search both modes; Live↔Cached toggle; destroy cache.

### Phase 6 — Messages actions

1. **Row context menu** (`item_context`): Copy as CSV (`csv` crate, delim `;`, header
   `PARTITION;OFFSET;KEY;VALUE;TIMESTAMP`, JSON values re-serialized compact), Copy key+value,
   Copy value, Copy key (selection → `cosmic::iced::clipboard::write` + status), Resend with
   key+value / Resend value only (selection sorted by timestamp → `Task(SendMessages)` →
   `kafka.send_messages` → status "Messages resent!").
2. **`src/ui/send_dialog.rs`** (port of krust `messages_send_dialog.rs`, 807 lines):
   partition `dropdown` (Random / By key / partition ids via async `kafka.fetch_partitions`
   when opened), Multiple `toggler`, Format `dropdown` (Key/Value/Key and Value — multi mode),
   separator `text_input` (default `,`), headers editor (name/value `text_input`s + Add button
   + list with Remove), Key `text_editor` (single mode), Message `text_editor` (multi: one per
   line), Send (destructive) / Cancel. Results via status.
3. **`src/ui/cache_settings_dialog.rs`** (port of krust `messages_cache_settings_dialog.rs`,
   622 lines): status group (topic name, partitions, messages count + refresh/copy — count via
   async `kafka.topic_message_count(Oldest)`); page-size `dropdown`; fetch-mode
   `segmented_button` (All / Oldest(n) / Newest(n) / From date-time: `widget::calendar` +
   h/m/s `spin_button`s 0-23/0-59/0-59, parse `NaiveDateTime` local tz, `dd/MM/yyyy`);
   Apply → if cache exists, confirm "delete cache and apply?" → destroy → save → refetch.
   Readonly variant (from topics Cache context menu): insensitive, no Apply.
4. **Verification**: `cargo build`; manual: copy CSV → clipboard starts with the header line;
   resend → messages appear on refetch; send dialog → message delivered to broker; cache
   settings Apply → refetch respects mode/date.

### Phase 7 — Auxiliary + polish

1. **`src/ui/settings_dialog.rs`**: threads `spin_button` 1–50 (restart-required note),
   timeout `spin_button` 0–1800 step 5, full-timestamp `toggler`, sort column `dropdown`
   (`MESSAGE_COLUMNS`) + order `dropdown` (`MessagesSortOrder::VALUES`), cache location row +
   folder button → `cosmic::dialog::file_chooser::open::Dialog::new().title(…).open_folder()`
   (xdg-portal feature, already enabled). Every change → `Settings::write()` immediately
   (krust semantics).
2. **`src/ui/cache_manager_dialog.rs`**: refresh button; disk usage (sysinfo `Disks` +
   `humansize` DECIMAL): `progress_bar` + "used / total (pct%)" for disk and cache folder;
   topics table (disk usage, Connection, Topic; sortable, default disk-usage desc) with
   per-row delete (context menu) → `MessagesWorker::cleanup_messages`.
3. **Shortcuts help dialog** (Ctrl+,): list of the six key binds.
4. **i18n**: all new UI strings → `fl!()` keys in `i18n/en/cosmic_krust.ftl` (template
   pattern); keep existing template keys.
5. **Home page**: app icon (`resources/icons/hicolor/scalable/apps/icon.svg`, swap in krust's
   `io.miguelbaldi.KRust.svg` art) + name + version.
6. **Window state**: size persisted via `on_window_resize` + `on_app_exit` (Phase 2 hook).
7. **Verification**: `cargo build && cargo clippy --all-targets -- -D warnings`; full manual
   pass of every screen against the test Kafka.

## Critical files & anchors

1. `krust/src/component/messages/messages_tab.rs` (1440 LOC) — the core screen being ported;
   every messages UX decision (toolbar, table, pagination, copy/resend, fetch pipeline) traces
   back to this file.
2. `krust/src/component/app.rs` (606 LOC) — shell wiring: factory outputs, connection↔topics↔
   messages page navigation, state.json handling, primary menu.
3. `krust/src/backend/kafka.rs` (1114 LOC) — full rdkafka API surface, task-progress call
   sites (400/412/691/718/804), murmur2 `KeyPartitioner` + unit tests.
4. `cosmic-krust/src/app.rs` — the shell being rewritten; template pattern for `nav_model()`,
   `header_start()` menus, `dialog()`, `context_drawer()`, `subscription()`, `key_binds`.
5. `libcosmic/examples/table-view/src/main.rs` — richest table reference: SingleSelect, header
   sorting, `item_context` menus, responsive `compact_table`.

## Verification

Per phase (run in `cosmic-krust`):

- `cargo build` — must be green at the end of every phase.
- `cargo clippy --all-targets` — green after Phase 2 and again after Phase 7 (`-D warnings`).
- `cargo test` — after Phase 1: murmur2 `KeyPartitioner` unit tests (krust kafka.rs ~1050)
  must pass; re-run at Phase 7.

Manual smoke (real Kafka — `krust/docker-compose.kafka.yml`, inspect contents before use):

- Phase 1: app starts with template shell; `cargo test` green.
- Phase 3: add connection → persists in `~/.local/share/KRust/application.db` across restart;
  SASL_PLAINTEXT connection with real password authenticates.
- Phase 4: create/delete/refresh topics; favourite persists; `__`-topics hidden.
- Phase 5: live fetch N messages → table rows; sort both modes; paginate; search; toggle
  Live↔Cached; destroy cache.
- Phase 6: copy CSV → clipboard begins `PARTITION;OFFSET;KEY;VALUE;TIMESTAMP`; resend →
  messages appear on refetch; send dialog → message delivered.
- Phase 7: settings write immediately and survive restart; cache manager reflects real disk
  usage; all six shortcuts work; window size restored after restart.

## Assumptions & contingencies

- **libcosmic dep unchanged**: git dep stays pinned (lock = local checkout `6486379cd`);
  user uncomments the `[patch]` block for local libcosmic development if needed.
- **No per-cell table widgets**: libcosmic table categories render text/icon only → cache pill
  becomes text + "Cache settings" context-menu item; favourite toggle becomes a context-menu
  item (pre-decided fallbacks).
- **No rubberband selection**: `MultiSelect` toggles per click; selection accumulates by
  clicking rows (pre-decided deviation).
- **No syntax highlighting**: `widget::text_editor` wrapper is pinned to
  `highlighter::PlainText` at this commit; JSON is pretty-printed but uncolored. If highlighting
   is later required: raw `iced_widget::text_editor` + `highlight_with::<Highlighter>` with the
  libcosmic `highlighter` feature (bypasses cosmic context-menu/theme integration) — out of
  scope unless asked.
- **No in-viewer search**: iced text_editor exposes no search API; the main search bar covers
  payload search (pre-decided deviation).
- **Window geometry**: persisted via `on_window_resize` + `on_app_exit`; if resize events prove
  unreliable, drop persistence rather than poll (pre-decided).
- **Single-instance**: COSMIC-standard (`single-instance` feature); krust was NON_UNIQUE —
  accepted deviation.
- **Fixed sidebar**: no OverlaySplitView in libcosmic; connections sidebar is a fixed 280px
  column (breakpoint collapse = optional polish, not planned).
- **Timestamps**: hardcoded `America/Sao_Paulo` (chrono-tz) kept as-is.
- **Packaging**: rpm/deb/appimage metadata and Windows installers out of scope for this UI
  rewrite; `sasl2-sys` Windows dep retained for compile parity.

## Investigation appendix (feature inventory driving the rewrite)

### Screens (krust/src/component/)

1. **app.rs** (606) — main window. `adw::ToastOverlay` → `adw::OverlaySplitView` (sidebar
   fraction 0.2136, max 600px; breakpoint ≤1510px collapses + toggle button). Sidebar:
   HeaderBar ("Connections" + add-connection + primary menu), StackSwitcher (Home/Topics/
   Messages), connections ListBox (factory rows), TaskManager bin. Content: HeaderBar
   (sidebar toggle) + StatusBar + Stack{Home(logo), TopicsPage, MessagesPage}. Window 800×600,
   size/maximized persisted via `State` (state.json). primary_menu: Settings, Add connection,
   Cache manager, Keyboard help, About. Only accelerator: Ctrl+Q quit.
2. **connection_page.rs** (395) — `adw::PreferencesDialog` "Connection": Name, Brokers,
   Security combo (PLAINTEXT / SASL_PLAINTEXT; SASL rows hidden when plaintext), SASL mechanism/
   username/password (PasswordEntryRow), ColorDialogButton color, Timeout SpinRow 0–1800s step 10,
   Save (suggested). Edit reloads from Repository; timeout <1 → None.
3. **connection_list.rs** (233) — sidebar row: Connect ToggleButton (colored bg = conn color;
   off → disconnect), Edit icon button, Remove icon button (AlertDialog confirm → Remove), name.
4. **topics_page.rs** (231) — TabOverview/TabBar/TabView, one tab per connection; tab menu:
   Toggle pin, Close; dedupe by title; tabs colorized per connection (CSS hack — do not port).
5. **topics_tab.rs** (714) — toolbar: SearchEntry (live `contains` filter), Favourites
   ToggleButton filter, Create/Delete/Refresh buttons. `ColumnView` columns: Favourite (star
   CheckButton, persists), Name (sortable), Partitions (sortable), Cache pill (FetchMode label +
   tooltip last-updated; click → readonly cache dialog). Sorted favourite-first. `__`-prefixed
   topics filtered. Row activate → open messages tab. Delete → confirm → async delete_topic.
6. **create_dialog.rs** (240) — Name entry, Partition SpinRow 1–1000, Replica SpinRow 1–50,
   Create (destructive)/Cancel → async create_topic.
7. **messages_page.rs** (346) — same tab pattern, title `[connection] topic`; tab menu adds
   "Copy topic name" (clipboard + status). Static MESSAGES_PAGE_BROKER for RefreshTopicTab.
8. **messages_tab.rs** (1440) — core screen. Vertical Paned: toolbar + ColumnView table |
   StackSwitcher + viewer + pagination CenterBox. Toolbar left: fetch (play), stop (cancel
   token), refresh cache, send messages, cache settings, Cache ToggleButton (Live↔Cached),
   cache timestamp label, Destroy cache (destructive). Toolbar right: SearchEntry (live filter in
   Live mode; Enter = server-side refetch in Cached), search scope combo (Value/Headers/
   ValueHeaders), fetch type combo (Newest/Oldest). Table: MultiSelection + rubberband; columns
   Partition/Offset/Key(40-char trunc)/Value(newlines→spaces, ellipsize)/Timestamp; header-click
   sorting → SetCacheOrder refetch in Cached mode; row select → viewer. Right-click PopoverMenu:
   Copy as CSV / key,value / value / key / Resend with key+value / Resend value only. Pagination
   (Cached): total, current entry, last, goto, prev/next, page-size combo
   [1000,2000,5000,7000,10000,20000,50000]. Live controls: Total counter + refresh, Max
   messages/partition SpinButton 1–500000. Fetch pipeline: Task(FetchMessages)+CancellationToken
   → MessagesWorker::get_messages → UpdateMessages (apply Settings sort in Live mode). Copy: csv
   crate, delim `;`, header PARTITION;OFFSET;KEY;VALUE;TIMESTAMP → clipboard. Resend: sorted by
   timestamp → Task(SendMessages) → kafka.send_messages. Status via STATUS_BROKER.
9. **message_viewer.rs** (349) — Stack{Value, Header}. Value: SearchEntry + sourceview5 View
   (read-only, monospace, line numbers, JSON detection → pretty-print + json highlight,
   in-viewer case-insensitive wrap-around search with highlight + Enter-next). Header: ColumnView
   Name/Value + right-click Copy → `name: value` lines.
10. **messages_send_dialog.rs** (807) — 90%-of-monitor dialog. Partition combo (Random / By key /
    partition ids via async fetch_partitions), Multiple switch, Format combo (Key/Value/Key and
    Value — multi mode), Key/Value separator entry (default `,`). Headers editor: name/value
    entries + Add/Remove + ColumnView. Payload: Key TextView (single) + Message TextView (multi:
    one per line). Send (destructive)/Cancel; results via status broker.
11. **messages_cache_settings_dialog.rs** (622) — Status group: topic name/partitions/messages
    count ActionRows with refresh+copy (count = async kafka.topic_message_count(Oldest)).
    Settings: Default page size combo; Fetch mode StackSwitcher{All, Oldest/Head(n), Newest/Tail
    (n), From date/time (date entry + Calendar popover + h/m/s spinners)}; Apply (suggested).
    Readonly variant (from topics Cache pill): insensitive, no Apply. Apply with existing cache →
    confirm "delete cache and apply?" → destroy → Update(cache). DEFAULT_MESSAGES_PER_PARTITION=
    10000. Date format dd/MM/yyyy HH:MM:SS local tz.
12. **cache_manager_dialog.rs** (566) — refresh button; Disk usage group: disk LevelBar +
    "used / total (pct%)" (sysinfo Disks + humansize DECIMAL), cache-folder LevelBar; Topics
    group: TypedColumnView (Disk usage [delete button + LevelBar + size], Connection, Topic
    sortable; default sort disk-usage desc); per-row delete → cleanup_messages.
13. **settings_dialog.rs** (345) — adw::PreferencesDialog 3 pages. Application: Threads SpinRow
    1–50 (requires restart), timeout SpinRow 0–1800 step 5. Messages: full-timestamp SwitchRow;
    sorting Column combo [Offset, Partition, Key, Date/time] + Order combo (Default/Asc/Desc);
    cache Location ActionRow + folder OpenDialog. Topics: empty. Every change → Settings::write()
    immediately.
14. **task_manager.rs** (504) — sidebar MenuButton → popover ListView of tasks (spinner +
    "Fetching N topics"/"Sending messages"/"…done!") + right-side popover with ProgressBar +
    cancel button. Protocol: AddTask/Progress(f64)/RemoveTask(2s delayed removal). Producers:
    kafka.rs, repository.rs, worker.rs via TASK_MANAGER_BROKER.
15. **status_bar.rs** (197) — CenterBox: Spinner + status text; elapsed duration ("Took {h}");
    adw::Banner Info/Warning(#ff9900)/Error(#e54b4b) with 2s auto-hide.
16. **modals/** — about (AboutDialog), utils (error alert, confirm alert builders).

### Data/domain (verified, backend scout)

- `KrustConnection{id,name,brokers_list,security_type,sasl_mechanism,sasl_username,
  sasl_password_encrypted,color,timeout}`; `KrustTopic{connection_id,name,cached,partitions,
  total,favourite}`; `KrustTopicCache{connection_id,topic_name,fetch_mode,fetch_value,
  default_page_size,last_updated}`; `KrustMessage{partition,offset,key,value,timestamp,headers}`;
  `KrustHeader{key,value}`; `Partition{id,offset_low,offset_high}`.
- Enums: `KrustConnectionSecurityType{PLAINTEXT,SASL_PLAINTEXT}`, `FetchMode{All,Tail,Head,
  FromTimestamp}`, `KafkaFetch{Newest,Oldest}`, `SearchScope{Value,Headers,ValueHeaders}`,
  `MessagesMode{Live,Cached{refresh}}`, `MessagesSortOrder{Default,Ascending,Descending}`,
  `MessagesSortColumn` (settings_dialog), `MultiFormat{Key,Value,KeyValue}`,
  `PartitionMode{Fixed,Random,ByKey}`, `TaskVariant{FetchMessages,SendMessages}`.
- Storage: `application.db` (kr_connection/kr_topic/kr_topic_cache, rusqlite_migration ×3 +
  password migration + recover-and-rebuild), per-topic `topic_{cid}_{name}.db` in cache_dir
  (kr_message; headers as RON), `settings.json`, `state.json` under
  `directories::ProjectDirs::from("io","miguelbaldi","KRust").data_local_dir()`
  (~/.local/share/KRust).
- `Settings{cache_dir,is_full_timestamp,messages_sort_column,messages_sort_column_order,
  threads_number,default_connection_timeout}` JSON, `Settings::read/write`.
- Timestamps: i64 epoch millis → chrono Utc → **hardcoded chrono-tz `America::Sao_Paulo`** →
  `"%d/%m/%Y %H:%M:%S"` (+`%.3f` variant).
- Errors: `ExternalError` thiserror enum in config.rs (portable).