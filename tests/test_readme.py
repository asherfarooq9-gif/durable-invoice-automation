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


def broken_rows(report: dict) -> list[tuple[str, str]]:  # type: ignore[type-arg]
    return [
        ("Invoices processed", str(report["invoices"])),
        ("Workers killed", str(report["worker_kills"])),
        ("**Invoices paid more than once**", f"**{report['double_payments']}**"),
        ("Verdict of the check", "failed" if not report["passed"] else "passed"),
    ]


def load(name: str) -> dict:  # type: ignore[type-arg]
    return json.loads((ROOT / "reports" / name).read_text(encoding="utf-8"))


def test_readme_tables_and_link_match_the_committed_reports() -> None:
    main, broken, second = (load(f"chaos{part}.json") for part in ("", "-broken-key", "-second-run"))
    readme = (ROOT / "README.md").read_text(encoding="utf-8")
    assert (main["passed"], broken["passed"], second["passed"]) == (True, False, True)
    assert broken["double_payments"] > 0
    for label, value in result_rows(main) + broken_rows(broken):
        assert f"| {label} | {value} |" in readme
    lost, twice = second["lost_invoices"], second["double_payments"]
    assert (
        f"{second['invoices']} invoices, {second['worker_kills']} kills, {lost} lost, {twice} paid twice"
        in readme
    )
    assert {report["ci_run"] for report in (main, broken, second)} == {main["ci_run"]}
    assert f"/actions/runs/{main['ci_run']}" in readme
