"""Weekly informational recovery summaries. No approval requests or per-incident email."""
from __future__ import annotations

import html
import os
from collections import Counter
from datetime import datetime

import resend
import structlog

log = structlog.get_logger(__name__)


def send_weekly_report(start: datetime, end: datetime, stats: list[dict], ai_summary: str = "") -> None:
    api_key = os.getenv("RESEND_API_KEY", "")
    recipient = os.getenv("ALERT_EMAIL", "")
    if not api_key or not recipient:
        raise RuntimeError("RESEND_API_KEY and ALERT_EMAIL must be configured")
    resend.api_key = api_key
    counts = Counter()
    errors = Counter()
    origins = Counter()
    for entry in stats:
        n = int(entry["total"])
        counts[entry["status"]] += n
        origins[entry.get("origin", "unknown")] += n
        errors[entry["error_type"]] += n
    total = sum(counts.values())
    recovered = counts["auto_fixed"]
    contained = counts["contained"]
    quarantined = counts["quarantined"]
    failed = counts["recovery_failed"]
    # Historical pending/approved records are counted, not rewritten.
    rows = "".join(
        f"<tr><td style='padding:8px'>{html.escape(str(k))}</td>"
        f"<td style='padding:8px;text-align:right'>{v}</td></tr>"
        for k, v in errors.most_common(8)
    ) or "<tr><td colspan='2'>No incidents recorded this week.</td></tr>"
    title = f"Pipeline Autopilot | Weekly recovery report | {start:%d %b}–{end:%d %b %Y}"
    success_pct = (100 * recovered / total) if total else None
    bar_colors = ["#8054f7", "#4e8af7", "#10bf96", "#f2a34a", "#b4a0fa"]
    chart = "".join(
        f"<tr><td style='padding:9px 4px;font-size:13px'>{html.escape(str(k).replace('_',' ').title())}</td>"
        f"<td style='width:54%;padding:9px'><div style='height:12px;background:#f1edfa;border-radius:9px'>"
        f"<div style='height:14px;width:{100*v/max(1,max(errors.values())):.1f}%;background:{bar_colors[i%5]};border-radius:9px'></div></div></td>"
        f"<td style='text-align:right;font-weight:bold'>{v:,}</td></tr>"
        for i,(k,v) in enumerate(errors.most_common(6))
    ) or "<tr><td>No incidents recorded in this reporting week.</td></tr>"
    font = "font-family:'Segoe UI',Helvetica,Arial,sans-serif"
    nav, grey, rule = "#19184e", "#74718e", "#e5defa"
    summary_text = html.escape(ai_summary) if ai_summary else ""
    rate_txt = f"{success_pct:.1f}%" if success_pct is not None else "n/a"
    top = errors.most_common(1)[0] if errors else None

    para = (f"During the reporting period the platform recorded <b>{total:,}</b> incidents, of which <b>{recovered:,}</b> "
            f"were corrected automatically" + (f" and <b>{failed:,}</b> could not be verified as successful" if failed else "") + ". "
            f"{origins['observed']:,} incidents were observed on live data and {origins['simulated']:,} came from deliberate failure testing"
            + (f"; {origins['unknown']:,} are legacy records." if origins['unknown'] else ".")
            + " Because simulated incidents are included, the recovery rate is not a production benchmark.")

    def kpi(label, value, last=False):
        border = "" if last else f"border-right:1px solid {rule};"
        return (f"<td width='25%' style='padding:12px 14px;{border}vertical-align:top'>"
                f"<div style='font-size:10px;letter-spacing:.8px;text-transform:uppercase;color:{grey}'>{label}</div>"
                f"<div style='font-size:26px;font-weight:700;color:{nav};padding-top:3px'>{value}</div></td>")

    def h(num, title):
        return (f"<div style='font-size:15px;font-weight:700;color:{nav};padding:22px 0 6px;border-bottom:1px solid {rule};margin-bottom:10px'>"
                f"{num}.&nbsp; {title}</div>")

    out_rows = [("Corrected automatically", recovered, "#0fbf96"),
                ("Held back / protected", contained + quarantined, "#4e8af7"),
                ("Recovery not verified", failed, "#e76a92")]
    outcome_html = "".join(
        f"<tr><td style='padding:8px 0;border-bottom:1px solid #eee9fb;font-size:13px;color:#2b2a4a'>"
        f"<span style='color:{c}'>&#9679;</span>&nbsp; {l}</td>"
        f"<td align='right' style='padding:8px 0;border-bottom:1px solid #eee9fb;font-size:13px;font-weight:700;color:{nav}'>{v:,}</td></tr>"
        for l, v, c in out_rows)

    findings = []
    if top:
        findings.append(f"<b>Recurring issue.</b> {html.escape(str(top[0]).replace('_',' ').title())} is the most frequent category "
                        f"({100*top[1]/max(1,total):.0f}% of incidents) and the clearest candidate for an upstream fix.")
    findings.append(f"<b>Automatic recovery.</b> {recovered:,} of {total:,} incidents ({rate_txt}) were corrected without manual action.")
    if failed:
        findings.append(f"<b>Unverified outcomes.</b> {failed:,} recoveries remain open for review in the Audit Log.")
    findings_html = "".join(f"<p style='margin:0 0 9px;font-size:13.5px;line-height:1.65;color:#2b2a4a'>{i}.&nbsp; {f}</p>"
                            for i, f in enumerate(findings, 1))

    recs = ["Review the most frequent incident categories and correct their cause upstream.",
            "Close out unverified recoveries in the Audit Log and tighten validation for those incident types.",
            "Keep automated validation on and compare this report week over week."]
    recs_html = "".join(
        f"<tr><td width='24' style='padding:8px 0;border-bottom:1px solid #eee9fb;font-size:13px;color:{grey};vertical-align:top'>{i}</td>"
        f"<td style='padding:8px 0;border-bottom:1px solid #eee9fb;font-size:13.5px;line-height:1.6;color:#2b2a4a'>{r}</td></tr>"
        for i, r in enumerate(recs, 1))

    body = f"""
    <div style="background:#f6f5fb;padding:26px 10px;{font};color:{nav}">
     <table align="center" width="100%" cellpadding="0" cellspacing="0" style="max-width:680px;background:#ffffff;border:1px solid {rule}">
      <tr><td style="height:5px;background:#8054f7;font-size:0;line-height:0">&nbsp;</td></tr>
      <tr><td style="padding:22px 36px 0">
        <table width="100%" cellpadding="0" cellspacing="0"><tr>
          <td style="font-size:11px;font-weight:700;letter-spacing:1.2px;color:{nav}">PIPELINE AUTOPILOT</td>
          <td align="right" style="font-size:11px;color:{grey}">Weekly Report</td></tr></table>
        <div style="border-bottom:1px solid {rule};margin-top:10px"></div>
      </td></tr>
      <tr><td style="padding:22px 36px 0">
        <div style="font-size:26px;font-weight:700;color:{nav};letter-spacing:-.4px">Weekly Pipeline Health &amp; Recovery Report</div>
        <div style="font-size:12px;color:{grey};margin-top:6px">Reporting period: {start:%d %b} &ndash; {end:%d %b %Y} (UTC) &nbsp;|&nbsp; Source: live pipeline records</div>
      </td></tr>
      <tr><td style="padding:0 36px 6px">
        {h(1, "Executive Summary")}
        <p style="margin:0 0 10px;font-size:13.5px;line-height:1.7;color:#2b2a4a">{para}</p>
        {f'<p style="margin:0 0 10px;font-size:13.5px;line-height:1.7;color:#2b2a4a">{summary_text}</p>' if summary_text else ''}
        <table width="100%" cellpadding="0" cellspacing="0" style="border-top:2px solid #8054f7;border-bottom:1px solid {rule};margin-top:12px"><tr>
          {kpi("Incidents", f"{total:,}")}{kpi("Auto-recovered", f"{recovered:,}")}{kpi("Not verified", f"{failed:,}")}{kpi("Recovery rate", rate_txt, True)}
        </tr></table>
        {h(2, "Outcome of Incidents")}
        <table width="100%" cellpadding="0" cellspacing="0">{outcome_html}</table>
        {h(3, "Incident Types")}
        <table width="100%" cellpadding="0" cellspacing="0">{chart}</table>
        <div style="font-size:11.5px;color:{grey};margin-top:6px">Bars show incident counts by type for the reporting week.</div>
        {h(4, "Key Findings")}
        {findings_html}
        {h(5, "Business Recommendations")}
        <table width="100%" cellpadding="0" cellspacing="0">{recs_html}</table>
      </td></tr>
      <tr><td style="padding:18px 36px 24px;border-top:1px solid {rule};font-size:11px;color:{grey}">Pipeline Autopilot &nbsp;|&nbsp; Confidential &nbsp;|&nbsp; Internal use only</td></tr>
     </table>
    </div>"""
    result = resend.Emails.send({
        "from": os.getenv("RESEND_FROM", "Pipeline Autopilot <onboarding@resend.dev>"),
        "to": [r.strip() for r in recipient.split(",") if r.strip()],
        "subject": title,
        "html": body,
    })
    if not result:
        raise RuntimeError("Resend returned no confirmation")
    log.info("weekly_report_sent", period=start.isoformat(), incidents=total)
