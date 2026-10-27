# Handoff — 2026-10-03 (Uroboros + **BellBeast**)

User is Thai-speaking — **reply in Thai**. Prior context: `handoff0210.md` (same folder) — Sessions 1–4 (OpenClaw removal, sequential start, MHxView responsive, Config tab). Read its **Lessons** sections before deploying.

| Repo | Path | Port |
|---|---|---|
| Uroboros (engine) | `C:\Users\peera\OneDrive\Desktop\Uroboros\Uroboros` | 8888 |
| **BellBeast** (UI + proxy) | `C:\Users\peera\OneDrive\Desktop\BellBeast\BellBeast` (branch `feat/responsive-dashboard`) | 443 |
| Deploy | `C:\Users\peera\OneDrive\Desktop\Fullscale_V2\` | — |

---

## Session 5 — LAB card status dots (CW/FW/TW pills, top-right box of MHxView LAB card)

### Problem (reported from the deploy machine)
Dots in front of `CW1 T … TW4 CL` were missing. Root cause (reproduced, see below):
- Uroboros `LabSummaryModule.QueryStatusLatest` (zone3) looked only at the **exact** current 4-hour slot (01,05,09,13,17,21) of today. At 09:40 it looked for 09:00, which was not imported yet → all 16 items `active:false, value_real:null`.
- BellBeast `LABview.js` classifies null as `"off"`, but `_BlockLAB.cshtml` had **no CSS for `.status-dot.off`** → invisible dot.

### User's rules (don't re-ask)
- Green = in control, red = out of control. Red exactly when the zone4 chart would shade that point (blue/red band). Same thresholds as `getStatusRules` in `LABview.js` (Normal/Emergency mode). No JS rule change was needed.
- Use the **latest non-null** value per parameter by cadence: CW/FW every 4 h, TW every 2 h. Example: at 12:00 → CW/FW 09:00, TW **11:00** (user wrote "12AM"; TW samples are on odd hours, so I used 11:00 — **user has not confirmed**, ask if relevant).
- Black = no data, only after the above fallback.

### Changes (uncommitted — review with `git diff`)
**Uroboros**
- `Uroboros/LabSummaryModule.cs`: new `internal static QueryStatusItems(conn, statusMap, nowLocal)`. Per item: anchor = `GetLatestStepAnchor(now, step 4|2, firstHour 1)`, looks back up to `StatusLookbackSlots = 6` slots (same span as the zone4 chart), takes newest non-null ≤ anchor. Adds `ts_local` to `LabStatusItemDto` (now `internal`). Removed unused `GetLatestFourHourAnchorHour`. Midnight (00:xx) now uses yesterday's slots (old code returned no items).
- `Uroboros.Tests/LabStatusTests.cs` (new, 4 tests). Suite **175/175 pass**. Note: tests must parse dates with `CultureInfo.InvariantCulture` — machine culture is th-TH (Buddhist year) and broke `DateTime.Parse`.

**BellBeast** (don't forget this repo)
- `BellBeast/Pages/MHxViewer/_BlockLAB.cshtml`: added `.status-dot.off` (black + faint inset ring).
- `BellBeast/wwwroot/js/LABview.js` `renderStatus`: pill `title` tooltip = `"<ts_local>  <value>"` or `"no data"`.
- `BellBeast/Program.cs` also has an **unrelated pre-existing** change (LabVenture proxy port 3001 → 8889) — not from this session; don't sweep into a LAB commit without asking.
- Dead code noticed, not removed: `renderStatusGrid` / `dotClass` in `_BlockLAB.cshtml` (~line 681+) read `x.state` (API never sends it) and default to green. `LABview.js` is the renderer actually used.

### Verification
- Scratchpad copy of `Fullscale_V2\Uroboros_proj` (real Fullscale_V2 DB untouched), user's two deploy responses reverse-seeded into `lab_import_daily`.
  - Old exe: reproduced all-null zone3 at 09:40.
  - New build: response 1 (data to 07:00) → TW1–4 CL green from 07:00, CW/FW black (no data in that response). Response 2 (09:00 imported) → all 16 green; screenshot of the card taken in browser pane.
- Test servers were run on real ports (Uroboros copy `http://+:8888/` — URL ACL exists; `+:8890` = access denied, `localhost:8890` works), BellBeast `dotnet run --no-launch-profile` binds 443 via Kestrel config regardless of `--urls`. **Both stopped afterwards.**
- Not tested: red dot rendering in browser (logic unchanged), Emergency mode.

### Next steps
1. Ask user to confirm TW slot (11:00 vs "12AM") and whether black dot is visible enough.
2. Deploy **both** repos when asked: Uroboros (`FolderProfile2`, restore deploy `appsettings.json`, back up first) and BellBeast (publish to scratch → backup → robocopy `/E /XD App_Data /XF appsettings.json appsettings.Development.json web.config`). See `handoff0210.md` Session 2/4 procedures.
3. Commit when asked — separate commit per repo; Uroboros has lots of unrelated uncommitted work from Sessions 1–2 (`git status`), stage only `LabSummaryModule.cs` + `LabStatusTests.cs`. BellBeast: stage `_BlockLAB.cshtml` + `LABview.js` only.
4. Optional: remove dead `renderStatusGrid`/`dotClass` in `_BlockLAB.cshtml`.

### Suggested skills
- `code-review` — review the Uroboros `LabSummaryModule.cs` diff and BellBeast LAB diff before commit.
- `run` — re-verify in the browser pane (remember: Uroboros copy on `+:8888`, BellBeast on 443, stop both after).
