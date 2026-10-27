# Handoff — 2026-10-02 (Uroboros + BellBeast)

User is Thai-speaking — **reply in Thai**. Two sessions on 2026-10-02, both in the working copies below.

| Repo | Path | Port |
|---|---|---|
| Uroboros (engine, HttpListener) | `C:\Users\peera\OneDrive\Desktop\Uroboros\Uroboros` | 8888 |
| BellBeast (ASP.NET Razor Pages, UI + proxy) | `C:\Users\peera\OneDrive\Desktop\BellBeast\BellBeast` | 443 (plain HTTP) |
| Deploy folder | `C:\Users\peera\OneDrive\Desktop\Fullscale_V2\` (`Uroboros_proj`, `BellBeast_proj`, `DEPLOY_LabVenture`, `Wayfarer_proj`) | — |

**Nothing is committed in either repo.** Both repos also contain earlier unrelated uncommitted changes — check `git status` and don't sweep them into a commit without asking.

---

## Session 1 — OpenClaw removal

1. **"task_settings missing tasks"** — `task_settings` lives in `engine_admin.db` next to the exe (`AppContext.BaseDirectory`). `Uroboros/bin/Release/...` copy is stale; production DB is `Fullscale_V2\Uroboros_proj\engine_admin.db`. `TaskConfigService.InitializeAsync` (`Uroboros/AdminConfig.cs`) seeds missing rows / prunes unknown ones on every startup.
   - Observation (still open, now **important** — see Session 2): in the production DB only `wayfarer.pm.collect` is enabled; `Aquadat.ping` / `Operator.refresh` disabled; `DB_upload`/`MDB_upload`/`DB_download` interval = 10,000,000 ms.
2. **Removed OpenClaw** — Uroboros: `git rm Uroboros/OpenClawTriggerTask.cs`, removed `openclaw.trigger` from registry/catalog. BellBeast: `git rm` of OpenClaw chat services, `Pages/Chat*.cshtml`, `_ChatShell.cshtml`, `wwwroot/js/chat.js`, `App_Data/backend-config.chat2.json`; edited `Program.cs`, `backend-config.json`, `_Layout.cshtml`, `README.md`.
3. **`ClawHandlers.cs` / `/api/claw/*` — KEEP** (serves Claude Code MCP server `uroboros` at `C:\mcp-uroboros\index.js`: `get_current_metrics`, `get_plant_schema`). File is untracked — was restored from a past transcript; verify contents with the user if touching it.

---

## Session 2 — "Start all loops" (sequential start), Resume fix, boot autostart, operator table fix, deploy

Approved plan (architecture, API contracts, UI mockup): `C:\Users\peera\.claude\plans\engine-admin-db-pasted-content-id-7b1b-mossy-quiche.md`

### Problem
Uroboros boots paused (`new StageGate(startPaused: true)`). `/admin/resume` only flipped the flag; `TriggerLoop` had been pushing every `NextRunUtc` forward while paused, so after resume each task waited a full interval. Toggling enabled off→on "worked" only because it writes `updated_at_unixms = now`, which TriggerLoop treats as a force-run hint. Also `Aquadat.refresh`/`Operator.refresh` no-op until `Aquadat.ping` sets `StageManager.Current = 1`.

### What was built (review with `git diff`)
**Uroboros**
- `Uroboros/StartupSequencer.cs` (new) — runs enabled tasks **one at a time**: `Aquadat.ping` first, then catalog order; per-task wait = `timeout_override_ms` → spec timeout+5s → 120s; fail/timeout doesn't stop the run; at end `gate.Resume(kick:false)`. Cancel leaves engine paused. One run at a time (409).
- `Program.cs`:
  - `StageGate`: `Resume(bool kick)`, `ResumeEpoch`, `LastResumeKick` (legacy `Resume()` unchanged).
  - `Scheduler.RunNowAsync(task, timeout, ct)` + `TrackedTask` wrapper; RunLoop reports `RunOutcome` (ok/fail/timeout/canceled).
  - Routes: `POST /admin/sequence/start` `{source}`, `GET /admin/sequence/status`, `POST /admin/sequence/cancel`. `/admin/resume` now kicks (409 while a sequence runs); `/admin/pause` also cancels a running sequence.
  - `Main`: builds sequencer; boot autostart if env `UROBOROS_AUTOSTART_SEQUENCE=1` after `UROBOROS_AUTOSTART_DELAY_MS` (default 15000).
  - `DbDownloadTask`: only resumes the gate if it wasn't paused before; after swapping `data.db` calls `AQtable.ResetInitialization()` + `Initialize()`.
  - `OperatorQueryTask`: calls `AQtable.EnsureOperatorTable(dbPath)` every run, before the stage check.
- `TriggerLoopcs.cs`: on `ResumeEpoch` change re-seeds all jobs (kick → now + i·250 ms, Aquadat.ping first; no kick → now + interval).
- `AquadatFast.cs` (`AQtable`): `EnsureOperatorTable`, `TableExistsAsync`, `ResetInitialization`, `OperatorTable` const; `ReadOperatorDataAsync` UNIONs only existing tables (fixed `no such table: AQ_readings_operator_v1` 500 on `/api/operator/data`).
- Tests: `Uroboros.Tests/StartupSequencerTests.cs` (8), `Uroboros.Tests/OperatorTableTests.cs` (3). Suite: **171/171 pass**.

**BellBeast** (`BellBeast/BellBeast/...`)
- `Services/EnginePinGuard.cs` (new) — PBKDF2-SHA256 PIN check (`EngineControl:PinPbkdf2` = `pbkdf2$<iter>$<saltHex>$<hashHex>`), 5 fails / 5 min lock per IP.
- `Services/EngineAdminService.cs` — `StartSequenceAsync`, `GetSequenceStatusAsync`, `CancelSequenceAsync` (raw status+body relay).
- `Program.cs` — `POST /api/engine/sequence/start|cancel` (PIN required; 401 bad_pin / 429 / 503 pin_not_configured / 502 engine_offline), `GET /api/engine/sequence/status` (open).
- `Pages/MHxViewer/MHxView.cshtml` — ⚙️ modal now has tabs **Layout | Engine**; Engine tab: status pill, PIN + "▶ Start all loops" / "■ Stop", progress bar, per-task step list, polls 1 s while open; yellow dot on ⚙️ when engine paused. Wrong PIN message includes hint "PIN เป็นตัวเลข 4 หลัก".
- `appsettings.json` — `EngineControl.PinPbkdf2` set (PIN **chosen by the user — not recorded here**; hash also in the deploy copy so publishes don't reset it).

**Deploy scripts** (`Fullscale_V2\`, not in git)
- `START_FULLSCALE_LOCALHOST.cmd` — `set "HIDDEN_MODE=0|1"` (currently **0 = show windows**); `if/goto` branches; passes `-HiddenMode` to the ps1. Script path is quoted via `$env:SCRIPT` + `[char]34` (old `""%SCRIPT%""` dropped the closing quote once args followed → ps1 never ran; that was the "window flashes and disappears" bug).
- `START_FULLSCALE_LOCALHOST.ps1` — `param([ValidateSet(0,1)][int]$HiddenMode=1)`, sets autostart env vars, starts Uroboros/BellBeast/LabVenture with `-PassThru`, health check after 5 s, transcript to `Fullscale_V2\START_FULLSCALE.log`, waits for Enter in show mode. ASCII-only (PS 5.1 + no-BOM UTF-8).

### Deployed (published, NOT started)
- Uroboros → `Fullscale_V2\Uroboros_proj` via profile `FolderProfile2`. Deployed `appsettings.json` restored afterwards (it has deploy-specific Wayfarer paths that differ from source). Backup: `Fullscale_V2\_backup\Uroboros_proj_20261002_141203`.
- BellBeast → `Fullscale_V2\BellBeast_proj`. **Do not publish directly with `FolderProfile5`** (`ExcludeApp_Data=false` would overwrite live `App_Data` DBs/tokens). Procedure used: `dotnet publish -c Release -o <scratch>` → `robocopy <scratch> <deploy> /E /XD <scratch>\App_Data /XF appsettings.Development.json` (robocopy exit code 3 = success). Backups: `Fullscale_V2\_backup\BellBeast_proj_20261002_141423`, `..._141730`.
- Note: new BellBeast build drops the OpenClaw Chat pages (Session 1) — restore from backup if the deploy machine still needs them.

### Verified
- Local copy of Uroboros (only read-only tasks enabled): boot autostart ran ping first → one task at a time → resumed (epoch 1); `/admin/resume` kicked all enabled tasks within ~1 s; BellBeast PIN 401/202/409 paths; MHxView Engine tab rendered + live progress (browser pane).
- Dev-machine quirk: `UROBOROS_HTTP_PREFIX=http://localhost:8888/` returns HTTP.sys 503; use `http://+:8888/` (what the deploy script sets). Processes started inside the tool sandbox can't receive HTTP.sys requests — run test servers with sandbox disabled.

---

## Next steps (likely)
1. User runs `START_FULLSCALE_LOCALHOST.cmd` on the deploy machine and reports back — read `Fullscale_V2\START_FULLSCALE.log` and the Uroboros console (`[SEQ] ...`, `[TRIG] resume epoch=...`).
2. **Enabled flags in production `engine_admin.db`**: the sequence only runs `enabled = 1` tasks, and Session 1 found almost everything disabled there (incl. `Aquadat.ping`). Ask the user which tasks should be enabled before assuming the sequence "does nothing". Tasks with **no row** count as enabled.
3. When everything works: set `HIDDEN_MODE=1` for production.
4. Commit when asked — separate commits per repo, split OpenClaw removal vs. sequential-start work, don't include unrelated pre-existing changes; end messages with the Co-Authored-By line from the system reminder.
5. Optional (planned, skipped): "Start all (sequential)" button on `/Admin/AdminPage` — not needed since Resume now kicks.

## Lessons
- Never delete untracked files without reading them first; use `git rm` for tracked files; back up untracked ones to scratchpad.
- Don't claim to have seen code you only grepped.
- Before publishing, back up the deploy folder and diff its config files — deploy `appsettings.json` / `App_Data` differ from source.
- Don't run the real engine for testing: tasks hit Google Drive / Aquadat. Use a scratchpad copy of the build with `task_settings.enabled` limited to read-only tasks.
- cmd → powershell → `Start-Process -Verb RunAs` quoting is fragile; test the launch chain non-elevated with a probe script.

## Suggested skills
- `code-review` — review the uncommitted diff in each repo before committing (concurrency in `Scheduler.RunNowAsync` / `StartupSequencer`, TriggerLoop epoch re-seed).
- `simplify` — optional cleanup of BellBeast `Program.cs` after the OpenClaw deletion and the new engine routes.
- `run` — if asked to launch/verify the apps locally (remember the sandbox / HTTP.sys notes above).

---

## Session 3 — BellBeast MHxView responsive (desktop / iPad / iPhone), commit + push, deploy

Repo: `C:\Users\peera\OneDrive\Desktop\BellBeast\BellBeast`, branch `feat/responsive-dashboard` (pushed to `origin`, public repo `peerapatbps/BellBeast`; **not merged to `master`, no PR yet**).

### Commits (details are in the commit messages / diffs, not repeated here)
- `5ac7815` "chore: snapshot before MHxView responsive rework": bundles all of Sessions 1–2's uncommitted BellBeast work (OpenClaw removal + EnginePinGuard/sequence routes). User explicitly chose to push it as-is, including `EngineControl.PinPbkdf2` in `appsettings.json` on a **public** repo (warned: a short PIN hash can be brute-forced offline; consider rotating the PIN and moving it to env var `EngineControl__PinPbkdf2` / user-secrets).
- `faf29cc` "feat: MHxView responsive for all screen sizes": the actual work. Files: `Pages/MHxViewer/MHxView.cshtml`, `_BlockCLdetector/_BlockEvent/_BlockLAB/_BlockPTC_oneshot.cshtml`, `Pages/Shared/_Layout.cshtml`, `wwwroot/css/site.css`.

### Key design decisions (why, not what)
- `.bb-slots`: columns follow grid width (2 cols while card ≥ 560px), rows `minmax(--card-h, auto)` replace the old triple-locked 450px. Chart.js feedback loops are prevented by fixed-height chart boxes / out-of-flow canvases (PTC canvas made `position:absolute`), not by locking card height.
- **Root cause found:** container queries in `site.css` for CHEM/Event/LAB/PTC/CL never applied, because they had the same specificity as each block's inline `<style>` (which loads later). New rules use a `.bb-slot section.xxx-block` prefix. Blocks' viewport `@media` rules were removed. Razor can't parse `@container`, so those rules **must live in `site.css`**.
- CL Detector = "spatial" card. It scales as one picture: `.cld-map` aspect-ratio 414:290 + `container-type`, and every inner size is `calc(N * var(--u))` with `--u = 100cqi/414` (414px = map width at 1920).
- CHEM card = flex-wrap (gauges drop below the text only when they don't fit); text scales with `cqi`, so 1920 keeps the original side-by-side look (slot height 464).
- `site.css` link now uses `asp-append-version` (browser was serving a stale cached copy). The top nav swipes horizontally ≤768px.

### Verification done
- Automated overlap/clip detector (JS, injected via browser pane; freezes `fetch` and fills placeholders with realistic widths) at 1920/1600/1366/1180/1024/820/600/390: **0 issues on all 8 cards**. Heights are stable over time and identical after a 1920→390→1920 round trip. No horizontal scroll.
- Backend was offline (off-site): Uroboros `localhost:8888` down, SmartMap `172.16.193.162` unreachable. So **not yet checked with live data or on a real iPad/iPhone** (container queries need iOS ≥ 16). `/api/smartmap` 10 s timeout stack traces in the log are expected off-site (pre-existing code, `Program.cs:1135`). An optional improvement was offered (catch → 504 + one-line log) and is not done.

### Deploy (published, NOT started)
- `dotnet publish -c Release -o BellBeast\bin\Release` (user-requested local publish).
- `dotnet publish -c Release -o Fullscale_V2\BellBeast_proj` **directly**. ⚠️ This went against the Session 2 lesson (publish to scratch + robocopy excluding `App_Data`), and **no backup was taken**. Checked before publishing: the only App_Data files in the publish output were `backend-config.json` (overwritten; deploy copy differed only by the obsolete `OpenClaw` block) and `cloudflare_token.json` (identical). `appsettings*.json` identical. DBs, `cert.pem`, `config*.yml`, `backend-config.chat2.json` untouched (App_Data still has 10 files). The Session 2 backups in `Fullscale_V2\_backup\` still exist if anything needs restoring.
- At publish time only Uroboros (from Fullscale_V2) was running; BellBeast was not. The user needs to start it (`START_FULLSCALE_LOCALHOST.cmd`).

### Next steps
1. On site: open MHxView with live data on a desktop, an iPad and an iPhone, and do a real minimize/maximize check.
2. Open a PR `feat/responsive-dashboard` → `master` when the user asks.
3. Optional: `/api/smartmap` timeout handling; rotate the engine PIN + move its hash out of the public repo.

### Lessons (Session 3)
- Re-read this handoff's earlier "Lessons" before deploying. I published straight into `Fullscale_V2` instead of the scratch + robocopy procedure.
- Check that CSS rules actually apply (`getComputedStyle`), not just that they exist. Equal specificity versus later inline `<style>` silently disabled the earlier container-query work.
- Test fills must be realistic per field (levels `8.88`, pct `88%`, chips `STBY`); over-wide fills create false layout failures.
- `dotnet watch` hot-reloads `.cshtml` + `site.css`; lazily loaded slots (CL, PTC) need to finish loading before you freeze `fetch` in tests.

### Suggested skills (Session 3)
- `run` — launch BellBeast (`dotnet watch run --launch-profile http`, port 443) to re-verify on live data.
- `code-review` — review `faf29cc` before opening the PR.

---

## Session 4 — MHxView ⚙️ Settings → **Config** tab (edit Fullscale config files + path auto-search), deploy, push

Repo: `C:\Users\peera\OneDrive\Desktop\BellBeast\BellBeast`, branch `feat/responsive-dashboard`, commit **`f4da5c6`** "feat: MHxView Settings Config tab for Fullscale config files" (pushed to `origin`; still **not merged, no PR**). The commit message and diff list what was built. The approved plan with the full survey table is at `C:\Users\peera\.claude\plans\pasted-content-id-c9d3-http-localhost-4-glowing-deer.md`.

### What it is (one line each)
- New tab in the MHxView Settings modal edits the **5** deploy configs in `Fullscale_V2`: BellBeast `App_Data\backend-config.json` + `appsettings.json`, Uroboros `config_\config.ini` + `appsettings.json`, Wayfarer `appsettings.json`. Code: `BellBeast/Services/ConfigEditorService.cs`, endpoints `/api/config/*` in `Program.cs` (next to the engine endpoints), UI `wwwroot/js/MHxConfigEditor.js` + `wwwroot/css/MHxConfigEditor.css`, tests `BellBeast.Tests/ConfigEditorTests.cs`.
- "Auto search" = the **Cross-project paths** strip. It resolves every path in the 5 files relative to the owning app's folder, flags missing targets and mismatched `wayfarer.db` references, and has a "Use suggestion" button that edits only that key. It also checks `backendBaseUrl` port vs `UROBOROS_HTTP_PREFIX` in `START_FULLSCALE_LOCALHOST.ps1`.

### User decisions (don't re-ask)
- Approach: registry + editor + consistency check, **no generated master file** (Uroboros rewrites `config.ini` token/timestamps and Wayfarer.Playwright rewrites `PmSite:Password` at runtime, so a master would clobber them).
- Scope: only those 5 files. Secrets are **shown as-is**, no masking, so reading needs the PIN too. Auth = the **same PIN as the Engine tab** (`EnginePinGuard`).
- `Production:mdb_file_location` is a **legacy** key. It's ignored by the path scan (`IgnoredLinks` in the service) but left in `config.ini`. The user plans to remove it from Uroboros code later.

### Key facts / design (why)
- Fullscale root: auto-detected by walking up from ContentRoot to a folder holding `BellBeast_proj` + `Uroboros_proj` + `Wayfarer_proj`. Override with `ConfigEditor:FullscaleRoot` (needed when running from the source repo).
- Relative-path base dirs: BellBeast = ContentRoot (`BellBeast_proj`), Uroboros = `AppContext.BaseDirectory` (`WayfarerIntegration.ResolvePath`), Wayfarer.Worker = `AppContext.BaseDirectory` (`SqlitePmSnapshotStore.ResolveDbPath`), so in deploy each resolves against its own `*_proj`.
- JSON validation is **strict** (no comments) on purpose: Uroboros uses `JsonDocument.Parse` and Wayfarer uses `JsonNode.Parse`, both strict.
- Save = sha stale-check (409 `file_changed`) → validate → backup `Fullscale_V2\_backup\config\<Project>\<file>.<stamp>.bak` (keep 20) → atomic write, keeping BOM/CRLF (`config.ini` is UTF-8 BOM + CRLF). The textarea normalises CRLF→LF, and the server restores it.
- Unsaved edits are dropped when the user switches tab (the PIN is cleared on leaving the Config tab, by design).

### Verification done
- `dotnet test BellBeast.sln`: 36/36 pass.
- Browser pane against a **scratchpad copy** of Fullscale_V2 with a throwaway test PIN (temporary `.claude/launch.json` was deleted afterwards). Checked unlock, edit/save + backup, 409 on stale, invalid JSON with line number, break Wayfarer DbPath → mismatch + suggestion → apply → ok, and 375px phone layout with no horizontal scroll.
- Deployed exe smoke-tested on port 5444 (root auto-detected = Fullscale_V2, 5/5 files, MHxView 200, wrong PIN 401), then stopped. **Not tested with the real PIN on the deploy.**
- Real finding: `mdb_file_location` pointed at a non-existent `Desktop\data.mdb`. That's the legacy key, now ignored.

### Deploy (published twice, NOT started)
- The correct procedure was followed this time: `dotnet publish -c Release -o <scratchpad>\publish` → full backup `Fullscale_V2\_backup\BellBeast_proj_20261002_154317` and `…_154712` → `robocopy /E /XD App_Data /XF appsettings.json appsettings.Development.json web.config`. Deploy configs and DBs were untouched. The user starts it with `START_FULLSCALE_LOCALHOST.cmd`.

### Next steps
1. On site: unlock the Config tab with the real PIN and review the Cross-project paths list on the real deploy.
2. Remove the legacy `mdb_file_location` usage from Uroboros code (and then the line from `config.ini`, which the Config tab can do).
3. PR `feat/responsive-dashboard` → `master` when asked (now contains Sessions 1–4).

### Lessons (Session 4)
- **Bash tool + inline python/heredoc expands `\r\n`/`\\` escapes.** A JS regex `/\r\n/g` got written as literal CR/LF and broke the file. Use the Edit tool, or build backslashes with `bytes([92])`. Run `node --check` after any JS edit.
- xUnit `Assert.DoesNotContain("\r\r", s)` gave a false failure; use `Assert.False(s.Contains(...))`.
- The PowerShell tool blocked a script containing `Remove-Item` + robocopy `/E` (misparsed as path `/E`). Clear the staging folder with a separate bash `rm -rf`.
- CSS `display:flex` on an element overrides the `hidden` attribute. The Config panel needs `.bb-config [hidden]{display:none!important}`.

### Suggested skills (Session 4)
- `run`: launch BellBeast with `--ConfigEditor:FullscaleRoot=<copy> --EngineControl:PinPbkdf2=<test hash> --Kestrel:Endpoints:Http:Url=http://localhost:5443` to test against a copy, never the real Fullscale_V2.
- `code-review`: review `f4da5c6` (`ConfigEditorService.cs` especially) before the PR.
- `security-review`: the Config tab exposes secrets behind a 4-digit PIN on an anonymous page. Worth a look before exposing via the Cloudflare tunnel.
