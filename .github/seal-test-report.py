#!/usr/bin/env python3
"""Print a compact surefire test summary (per module totals + skipped tests with reasons)."""
import glob
import os
import sys
import xml.etree.ElementTree as ET

modules = {}
skipped = []
for path in sorted(glob.glob("**/target/surefire-reports/TEST-*.xml", recursive=True)):
    module = path.split("/target/surefire-reports/")[0]
    try:
        root = ET.parse(path).getroot()
    except ET.ParseError:
        continue
    m = modules.setdefault(module, [0, 0, 0, 0])
    for case in root.iter("testcase"):
        m[0] += 1
        if case.find("failure") is not None:
            m[1] += 1
        elif case.find("error") is not None:
            m[2] += 1
        elif case.find("skipped") is not None:
            m[3] += 1
            node = case.find("skipped")
            reason = (node.get("message") or (node.text or "")).strip().splitlines()
            reason = reason[0] if reason else "no reason given by runner"
            skipped.append(f"{case.get('classname')}.{case.get('name')} -- {reason}")

print("=" * 72)
print("SEAL TEST REPORT (surefire)")
print("=" * 72)
tot = [0, 0, 0, 0]
for module, (t, f, e, s) in sorted(modules.items()):
    print(f"{module}: run={t} passed={t - f - e - s} failures={f} errors={e} skipped={s}")
    tot = [a + b for a, b in zip(tot, (t, f, e, s))]
t, f, e, s = tot
print("-" * 72)
print(f"TOTAL: tests run={t}, passed={t - f - e - s}, failures={f}, errors={e}, skipped={s}")
print(f"SKIPPED TESTS ({len(skipped)}):")
for line in skipped:
    print(f"  SKIPPED {line}")
sys.exit(1 if (f or e or t == 0) else 0)
