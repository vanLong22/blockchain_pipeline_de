"""Evaluate diagnostic classifications using recorded failure-injection cases."""

import json
from datetime import date
from pathlib import Path
from typing import Any

from agent.diagnostic import DiagnosticAgent


class FixtureTools:
    def __init__(self, case: dict[str, Any]) -> None:
        self.case = case

    def fetch_failed_job_run_logs(self, run_id: str) -> str:
        assert run_id == self.case["run_id"]
        return self.case["logs"]

    def query_pipeline_runs(self, process_date: date, limit: int) -> list[dict[str, Any]]:
        assert process_date == date(2026, 12, 24)
        assert limit > 0
        return self.case["pipeline_runs"]

    def describe_table_detail(self, table_name: str) -> dict[str, Any]:
        assert table_name == self.case["table_name"]
        return self.case["table_detail"]

    def compare_yesterday_today_schema(
        self,
        table_name: str,
        yesterday: date,
        today: date,
    ) -> dict[str, Any]:
        assert table_name == self.case["table_name"]
        assert (today - yesterday).days == 1
        return self.case["schema_comparison"]


def main() -> int:
    cases_path = Path(__file__).parent / "cases" / "failure_cases.json"
    cases = json.loads(cases_path.read_text(encoding="utf-8"))
    mistakes: dict[str, int] = {}
    correct = 0
    total_calls = 0
    total_cost = 0
    results = []

    for case in cases:
        agent = DiagnosticAgent(FixtureTools(case))
        output = agent.diagnose(
            case["run_id"],
            table_name=case["table_name"],
            today=date(2026, 12, 24),
        )
        is_correct = output["root_cause"] == case["expected_root_cause"]
        correct += int(is_correct)
        total_calls += agent.tool_calls
        total_cost += agent.cost_units
        if not is_correct:
            mistake = f"{case['expected_root_cause']} -> {output['root_cause']}"
            mistakes[mistake] = mistakes.get(mistake, 0) + 1
        results.append(
            {
                "case": case["name"],
                "expected": case["expected_root_cause"],
                "predicted": output["root_cause"],
                "correct": is_correct,
                "tool_calls": agent.tool_calls,
                "cost_units": agent.cost_units,
            }
        )

    report = {
        "case_count": len(cases),
        "accuracy": correct / len(cases) if cases else 0.0,
        "average_tool_calls_per_run": total_calls / len(cases) if cases else 0.0,
        "average_cost_units_per_run": total_cost / len(cases) if cases else 0.0,
        "common_mistakes": sorted(
            ({"mistake": key, "count": count} for key, count in mistakes.items()),
            key=lambda item: (-item["count"], item["mistake"]),
        ),
        "results": results,
    }
    print(json.dumps(report, indent=2))
    return 0 if correct == len(cases) else 1


if __name__ == "__main__":
    exit_code = main()
    if exit_code:
        raise SystemExit(exit_code)
