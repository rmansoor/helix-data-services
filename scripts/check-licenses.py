#!/usr/bin/env python3
"""Licence check of the plugin package (CWDI-502): every component in the CycloneDX SBOM must carry a licence that is
Apache-2.0, MIT or BSD compatible. A component with a choice of licences ("EPL-2.0 OR BSD-3-Clause") passes when one of
them is allowed. A component with no licence in its pom is listed in KNOWN below, with where its licence was checked.

Usage: scripts/check-licenses.py hpk/target/bom.json
"""
import json
import re
import sys

ALLOWED = {
    "Apache-2.0", "MIT", "MIT-0", "BSD-2-Clause", "BSD-3-Clause", "ISC", "0BSD", "Unlicense", "CC0-1.0",
    "BSD-3-Clause-No-Nuclear-License", "EDL-1.0", "Bouncy-Castle", "UPL-1.0", "PostgreSQL", "Zlib", "Python-2.0",
}

# licence names found in poms that carry no SPDX id
NAMES = [
    (r"apache.*2", "Apache-2.0"),
    (r"\bmit\b", "MIT"),
    (r"bsd.*3|new bsd|revised bsd|3-clause", "BSD-3-Clause"),
    (r"bsd.*2|simplified bsd|2-clause", "BSD-2-Clause"),
    (r"^bsd$|bsd license|bsd style", "BSD-3-Clause"),
    (r"eclipse distribution license", "EDL-1.0"),
    (r"bouncy castle", "Bouncy-Castle"),
    (r"universal permissive", "UPL-1.0"),
    (r"public domain|cc0", "CC0-1.0"),
    (r"go license", "BSD-3-Clause"),
]

# components whose pom names no licence; checked by hand against the project's own licence file
KNOWN = {
}


def licences(component):
    out = []
    for entry in component.get("licenses", []):
        if "expression" in entry:
            out.append(entry["expression"])
            continue
        lic = entry.get("license", {})
        if lic.get("id"):
            out.append(lic["id"])
        elif lic.get("name"):
            name = lic["name"].strip()
            for pattern, spdx in NAMES:
                if re.search(pattern, name, re.IGNORECASE):
                    out.append(spdx)
                    break
            else:
                out.append("name:" + name)
    return out


def allowed(lic):
    # an expression: any alternative allowed (OR); every part of an AND allowed
    for alternative in re.split(r"\s+OR\s+", lic.strip("() ")):
        parts = [p.strip("() ") for p in re.split(r"\s+AND\s+", alternative)]
        if all(p.split(" WITH ")[0].strip() in ALLOWED for p in parts):
            return True
    return False


def main(path):
    bom = json.load(open(path, encoding="utf-8"))
    components = bom.get("components", [])
    bad = []
    rows = []
    for c in components:
        coord = f'{c.get("group", "")}:{c.get("name")}:{c.get("version", "")}'
        found = licences(c) or ([KNOWN[coord.rsplit(":", 1)[0]]] if coord.rsplit(":", 1)[0] in KNOWN else [])
        ok = any(allowed(x) for x in found)
        rows.append((coord, " | ".join(found) or "(none)", "ok" if ok else "REFUSED"))
        if not ok:
            bad.append(coord)
    width = max((len(r[0]) for r in rows), default=10)
    for coord, lic, verdict in sorted(rows):
        print(f"{coord:<{width}}  {verdict:<7}  {lic}")
    print(f"\n{len(components)} components, {len(bad)} refused")
    if bad:
        print("Refused (not Apache-2.0/MIT/BSD compatible, or no licence known):", *bad, sep="\n  ")
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv[1] if len(sys.argv) > 1 else "hpk/target/bom.json"))
