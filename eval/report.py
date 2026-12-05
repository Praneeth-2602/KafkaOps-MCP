"""Evaluation report: confusion matrix and Wilson confidence intervals.

Takes the list of ``(scenario_name, verdict)`` pairs produced by
``eval.faults.runner.run_all`` and prints per-scenario accuracy with 95%
Wilson intervals plus the full confusion matrix.
"""

from __future__ import annotations

import math
from collections import Counter, defaultdict

Z = 1.96  # 95% confidence


def wilson(p: float, n: int) -> tuple[float, float]:
    if n == 0:
        return (0.0, 0.0)
    center = (p + Z * Z / (2 * n)) / (1 + Z * Z / n)
    half = (Z / (1 + Z * Z / n)) * math.sqrt(p * (1 - p) / n + Z * Z / (4 * n * n))
    lo = max(0.0, center - half)
    hi = min(1.0, center + half)
    return (lo, hi)


def build_report(results, scenarios):
    expected_map = {s.name: s.expected for s in scenarios}
    verdicts = sorted({v for _, v in results})
    # confusion matrix: rows = expected scenario, cols = observed verdict
    matrix = defaultdict(Counter)
    correct = defaultdict(int)
    total = defaultdict(int)
    for scenario_name, verdict in results:
        total[scenario_name] += 1
        if verdict in expected_map[scenario_name]:
            correct[scenario_name] += 1
        matrix[scenario_name][verdict] += 1

    lines = []
    lines.append("KafkaOps Phase 3 fault-injection report")
    lines.append("=" * 58)
    lines.append("")
    lines.append(f"{'scenario':<14} {'expected':<20} {'accuracy':>10} {'wilson 95%':>18}")
    lines.append("-" * 58)
    for s in scenarios:
        name = s.name
        n = total[name]
        acc = correct[name] / n if n else 0.0
        lo, hi = wilson(acc, n)
        exp = ", ".join(sorted(s.expected))
        lines.append(f"{name:<14} {exp:<20} {acc:>8.1%}  [{lo:.3f}, {hi:.3f}]")
    lines.append("")
    lines.append("Confusion matrix (rows=expected, cols=observed verdict):")
    header = "".join(f"  {v:>10}" for v in verdicts)
    lines.append(f"{'expected':<14}{header}")
    for s in scenarios:
        row = matrix[s.name]
        cells = "".join(f"  {row.get(v, 0):>10}" for v in verdicts)
        lines.append(f"{s.name:<14}{cells}")
    lines.append("")
    lines.append(f"Total runs: {len(results)}")
    return "\n".join(lines)
