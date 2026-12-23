"""The README may only state numbers that are in the committed report."""

import json
from pathlib import Path

ROOT = Path(__file__).parent.parent


def result_rows(report: dict) -> list[tuple[str, str]]:  # type: ignore[type-arg]
    control = report["control_without_stable_key"]
    books = report["books"]
    return [
        ("Invoices processed", str(report["invoices"])),
        ("Workers killed", str(report["worker_kills"])),
        ("Times all three workers were down together", str(report["rounds_with_all_workers_down"])),
        ("Steps cut off and run again", str(sum(report["steps_interrupted_and_rerun"].values()))),
        (
            "Payments the provider was asked for more than once",
            str(report["charges_requested_more_than_once"]),
        ),
        ("**Lost invoices**", f"**{report['lost_invoices']}**"),
        ("**Double payments**", f"**{report['double_payments']}**"),
        (
            "Ledger total and provider total (EUR)",
            f"{books['ledger_total_minor'] / 100:,.2f} and {books['provider_net_minor'] / 100:,.2f}",
        ),
        (
            "Control without a stable key: paid more than once",
            f"{control['paid_more_than_once']} of {control['payments']}",
        ),
    ]


def test_readme_table_and_link_match_the_committed_report() -> None:
    report = json.loads((ROOT / "reports" / "chaos.json").read_text(encoding="utf-8"))
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert report["passed"] is True
    for label, value in result_rows(report):
        assert f"| {label} | {value} |" in readme
    assert f"/actions/runs/{report['ci_run']}" in readme
