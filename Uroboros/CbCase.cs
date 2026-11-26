#nullable enable
using System;
using System.Collections.Generic;
using System.Linq;
using System.Text.Json.Nodes;

namespace Uroboros
{
    // =====================================================================================
    // Connector box — case box (design 07 §0, §5, §6, §8 step 6).
    // Applies the case_action the checker recorded from the matching rule:
    //   open       → open a case for the param (an already open case gets the event attached instead)
    //   attach     → attach to the open case (none open → open one: the problem is still there)
    //   close      → close the open case as "paired" (time2 − time1); no open case → nothing to close
    //   switchover → never opens a case; an open case of the group is closed as "switchover"
    //   none       → nothing
    // Redundant groups also record which member went out / came in (swap_out / swap_in) when a case closes.
    // Every action is applied exactly once (ev_event.case_done_at), in event time order, inside the caller's
    // transaction so a verdict and its case change commit together.
    // =====================================================================================

    public sealed record CaseOutcome(long EventId, string Action, string Result, long? CaseId);

    public sealed class CbCaseBox
    {
        public const string By = "case";

        private readonly CbRegistrySnapshot _s;

        public CbCaseBox(CbRegistrySnapshot snapshot) => _s = snapshot;

        /// <summary>Apply one event's case_action (no-op if already applied or not decided yet).</summary>
        public CaseOutcome? Apply(CbRuntimeTx u, long eventId)
        {
            var e = u.GetEvent(eventId);
            if (e is null || e.Status is null || e.CaseAction is null || e.CaseDoneAt is not null) return null;

            var open = u.GetOpenCase(e.ParamId);
            CaseOutcome r;
            switch (e.CaseAction)
            {
                case "open":
                    if (open is null) r = new(e.Id, e.CaseAction, "opened", u.OpenCase(e.Id, By));
                    else { u.AttachToCase(open.Id, e.Id, "attach"); r = new(e.Id, e.CaseAction, "attached_to_open", open.Id); }
                    break;

                case "attach":
                    if (open is null) r = new(e.Id, e.CaseAction, "opened", u.OpenCase(e.Id, By));
                    else { u.AttachToCase(open.Id, e.Id, "attach"); r = new(e.Id, e.CaseAction, "attached", open.Id); }
                    break;

                case "close":
                    if (open is null) r = new(e.Id, e.CaseAction, "no_open_case", null);
                    else
                    {
                        MarkSwaps(u, open, e, sameEvent: false);
                        u.CloseCase(open.Id, e.Id, "paired", By);
                        r = new(e.Id, e.CaseAction, "closed", open.Id);
                    }
                    break;

                case "switchover":
                    if (open is null) r = new(e.Id, e.CaseAction, "no_case_needed", null);
                    else
                    {
                        MarkSwaps(u, open, e, sameEvent: true);
                        u.CloseCase(open.Id, e.Id, "switchover", By);
                        r = new(e.Id, e.CaseAction, "closed", open.Id);
                    }
                    break;

                default: // "none"
                    r = new(e.Id, e.CaseAction, "none", null);
                    break;
            }
            u.MarkCaseDone(e.Id);
            return r;
        }

        /// <summary>Apply every decided-but-not-applied event, oldest first.</summary>
        public List<CaseOutcome> ApplyPending(CbRuntimeStore rt, int limit = 100)
            => rt.Run(u => u.PendingCaseActions(limit).Select(e => Apply(u, e.Id)).OfType<CaseOutcome>().ToList());

        /// <summary>Close open cases older than the param's settle.case_timeout_sec (absent = never).</summary>
        public List<EvCase> CloseTimedOut(CbRuntimeStore rt, DateTimeOffset now)
            => rt.Run(u =>
            {
                var closed = new List<EvCase>();
                foreach (var c in u.ListCases("open", null, 5000))
                {
                    var p = _s.Params.SingleOrDefault(x => x.Id == c.ParamId);
                    if (p?.SettleJson is null) continue;
                    if (JsonNode.Parse(p.SettleJson) is not JsonObject so || so["case_timeout_sec"] is not JsonValue tv
                        || !tv.TryGetValue<double>(out var timeout)) continue;
                    if ((now - c.TOpen).TotalSeconds >= timeout) closed.Add(u.CloseCase(c.Id, null, "timeout", By));
                }
                return closed;
            });

        /// <summary>Operator closes a case by hand (POST /api/cb/cases/{id}/close).</summary>
        public EvCase CloseByOperator(CbRuntimeStore rt, long caseId, string by, string? note = null)
        {
            if (string.IsNullOrWhiteSpace(by)) throw new ArgumentException("operator close needs who");
            return rt.Run(u =>
            {
                var c = u.CloseCase(caseId, null, "operator_closed", by);
                if (note != null) u.Note(null, caseId, note, by);
                return c;
            });
        }

        /// <summary>
        /// Redundant group only. Members that went down ('-') and members that came up ('+'):
        ///   switchover (one event)  : '-' triggers of the event → swap_out, '+' triggers → swap_in
        ///   paired close (two events): '-' triggers of the case's open event → swap_out,
        ///                              '+' triggers of the closing event → swap_in;
        ///                              a member that went down and came back itself is not a swap.
        /// </summary>
        private void MarkSwaps(CbRuntimeTx u, EvCase open, EvEvent closing, bool sameEvent)
        {
            if (open.GroupId is not { } gid) return;
            var g = _s.Groups.SingleOrDefault(x => x.Id == gid);
            if (g is null || g.Kind != "redundant") return;

            var closeTr = u.TriggersOf(closing.Id);
            var down = (sameEvent ? closeTr : u.TriggersOf(open.OpenEventId))
                .Where(t => t.Dir == '-' && t.EquipmentId is not null).Select(t => t.EquipmentId!.Value).ToHashSet();
            var up = closeTr.Where(t => t.Dir == '+' && t.EquipmentId is not null).Select(t => t.EquipmentId!.Value).ToHashSet();
            var back = down.Intersect(up).ToHashSet();

            foreach (var eq in Ordered(gid, down.Except(back))) u.AttachToCase(open.Id, closing.Id, "swap_out", eq);
            foreach (var eq in Ordered(gid, up.Except(back))) u.AttachToCase(open.Id, closing.Id, "swap_in", eq);
        }

        private IEnumerable<long> Ordered(long groupId, IEnumerable<long> equipment)
        {
            var pos = _s.GroupMembers.Where(m => m.GroupId == groupId).ToDictionary(m => m.EquipmentId, m => m.Position);
            return equipment.OrderBy(e => pos.TryGetValue(e, out var p) ? p : "~", StringComparer.Ordinal);
        }
    }
}
