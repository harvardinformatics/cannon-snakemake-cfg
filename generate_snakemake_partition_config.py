#!/usr/bin/env python3
"""Generate Cannon Snakemake partition config from Slurm partition metadata.

Design:
- Uses explicit partition dictionaries for active and commented partitions.
- Uses only values parsed from scontrol (no resource defaults).
- Can render comments from static dicts or auto-generated metadata.
- Renders commented partitions from parsed values, prefixed with '#'.
- Supports include/exclude partition selection overlays.
- Never writes cannon-snakemake.yml.
"""

from __future__ import annotations

import argparse
import datetime as dt
import os
import re
import subprocess
import shlex
import sys
from typing import Dict, List, Optional, Set, Tuple

ACTIVE_PARTITIONS: Dict[str, str] = {
    "sapphire": "Standard compute partition - Sapphire Rapids",
    "shared": "Shared compute partition - Cascade Lake",
    "bigmem": "High memory partition - Sapphire Rapids",
    "bigmem_intermediate": "High memory intermediate (longer runtime) - Ice Lake",
    "gpu": "GPU partition with A100 - Ice Lake",
    "gpu_h200": "GPU partition with H200 - Sapphire Rapids",
    "intermediate": "Intermediate partition (longer runtime) - Sapphire Rapids",
    "unrestricted": "Unrestricted partition (no time limit; omit max_runtime if unlimited) - Cascade Lake",
}

COMMENTED_PARTITIONS: Dict[str, str] = {
    "test": "Test partition - Sapphire Rapids (12 hour limit, max 112 cores total)",
    "gpu_test": "GPU test partition - Ice Lake (A100 MIG instances)",
    "serial_requeue": "",
    "gpu_requeue": "",
    "remoteviz": "remoteviz partition is currently down, so commented out",
}

KEY_ORDER: List[str] = [
    "max_runtime",
    "max_mem_mb",
    "max_cpus_per_task",
    "max_nodes",
    "max_threads",
    "max_gpu",
    "available_gpu_models",
    "max_cpus_per_gpu",
]


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Generate Cannon snakemake partition config")
    src = parser.add_mutually_exclusive_group()
    src.add_argument("--scontrol-file", help="Path to file with `scontrol show partition -o` output")
    src.add_argument("--scontrol-text", help="Raw `scontrol show partition -o` output")
    parser.add_argument("--output", help="Output YAML path (default: unique cannon-snakemake.generated-*.yml)")
    parser.add_argument(
        "--mem-buffer-gb",
        type=int,
        default=15,
        help="Subtract this many GB (decimal) from derived max_mem_mb as a safety buffer (default: 15)",
    )
    parser.add_argument(
        "--comment-mode",
        choices=["static", "auto", "hybrid"],
        default="auto",
        help="Comment source: static=dict text, auto=generated from parsed data, hybrid=auto with static fallback",
    )
    parser.add_argument(
        "--include",
        action="append",
        default=[],
        help="Partitions to include/uncomment. Repeatable or comma-separated.",
    )
    parser.add_argument(
        "--exclude",
        action="append",
        default=[],
        help="Partitions to exclude/comment out. Repeatable or comma-separated.",
    )
    parser.add_argument("--force", action="store_true", help="Allow overwrite of output")
    parser.add_argument(
        "--list-partitions",
        action="store_true",
        help="List partition names available from current scontrol input/context and exit",
    )
    parser.add_argument(
        "--debug-partition",
        help="Print derivation details for one partition from current scontrol input/context and exit",
    )
    return parser.parse_args()


def parse_partition_selection(values: List[str]) -> List[str]:
    out: List[str] = []
    seen: Set[str] = set()
    for item in values:
        for tok in item.split(","):
            name = tok.strip()
            if not name or name in seen:
                continue
            seen.add(name)
            out.append(name)
    return out


def warn(message: str) -> None:
    print(f"WARNING: {message}", file=sys.stderr)


def slurm_time_to_minutes(value: str) -> Optional[int]:
    v = value.strip()
    if not v or v.upper() in {"UNLIMITED", "INFINITE"}:
        return None
    if "-" in v:
        days_s, hhmmss = v.split("-", 1)
        days = int(days_s)
    else:
        days = 0
        hhmmss = v
    parts = hhmmss.split(":")
    if len(parts) == 3:
        hh, mm, ss = (int(x) for x in parts)
    elif len(parts) == 2:
        hh, mm = (int(x) for x in parts)
        ss = 0
    else:
        hh = int(parts[0])
        mm = 0
        ss = 0
    out = days * 24 * 60 + hh * 60 + mm
    if ss > 0:
        out += 1
    return out


def parse_size_to_mb(value: str) -> Optional[int]:
    v = value.strip()
    if not v or v.upper() in {"UNLIMITED", "N/A", "UNKNOWN"}:
        return None
    m = re.match(r"^(\d+)([KMGTP]i?|)$", v, re.IGNORECASE)
    if not m:
        return None
    num = int(m.group(1))
    unit = m.group(2).upper()
    factors = {
        "": 1,
        "K": 1 / 1024,
        "KI": 1 / 1024,
        "M": 1,
        "MI": 1,
        "G": 1024,
        "GI": 1024,
        "T": 1024 * 1024,
        "TI": 1024 * 1024,
        "P": 1024 * 1024 * 1024,
        "PI": 1024 * 1024 * 1024,
    }
    if unit not in factors:
        return None
    return int(num * factors[unit])


def apply_mem_buffer_mb(mem_mb: int, mem_buffer_gb: int) -> int:
    if mem_buffer_gb <= 0:
        return mem_mb
    buffered = mem_mb - (mem_buffer_gb * 1000)
    return max(1, buffered)


def parse_int_field(value: str) -> Optional[int]:
    v = value.strip()
    if not v or v.upper() in {"UNLIMITED", "INFINITE", "N/A", "UNKNOWN"}:
        return None
    if v.isdigit():
        return int(v)
    return None


def parse_scontrol_line(line: str) -> Dict[str, str]:
    out: Dict[str, str] = {}
    for token in line.strip().split():
        if "=" in token:
            k, v = token.split("=", 1)
            out[k] = v
    return out


def choose_cpus_per_task(fields: Dict[str, str]) -> Optional[int]:
    max_cpn = parse_int_field(fields.get("MaxCPUsPerNode", ""))
    if max_cpn is not None:
        return max_cpn

    total_cpus = parse_int_field(fields.get("TotalCPUs", ""))
    total_nodes = parse_int_field(fields.get("TotalNodes", ""))
    if total_cpus is not None and total_nodes is not None and total_nodes > 0:
        return max(1, int(total_cpus / total_nodes))
    return None


def parse_max_nodes(fields: Dict[str, str]) -> Optional[int]:
    raw = fields.get("MaxNodes", "")
    if raw:
        if "-" in raw:
            raw = raw.split("-", 1)[1]
        v = parse_int_field(raw)
        if v is not None:
            return v

    # Real Cannon output commonly uses MaxNodes=UNLIMITED; fall back to visible node count.
    total_nodes = parse_int_field(fields.get("TotalNodes", ""))
    if total_nodes is not None and total_nodes > 0:
        return total_nodes

    # Conservative final fallback to ensure field presence.
    return 1


def parse_tres_map(fields: Dict[str, str]) -> Dict[str, str]:
    out: Dict[str, str] = {}
    for part in fields.get("TRES", "").split(","):
        part = part.strip()
        if "=" not in part:
            continue
        k, v = part.split("=", 1)
        out[k] = v
    return out


def mem_per_node_from_tres_mb(fields: Dict[str, str]) -> Optional[int]:
    tres = parse_tres_map(fields)
    total_mem_mb = parse_size_to_mb(tres.get("mem", ""))
    total_nodes = parse_int_field(fields.get("TotalNodes", ""))
    if total_mem_mb is None or total_nodes is None or total_nodes <= 0:
        return None
    return max(1, int(total_mem_mb / total_nodes))


def gpu_details(fields: Dict[str, str]) -> Tuple[Optional[int], List[str]]:
    # TRES gpu counts are partition totals; convert to per-node where possible.
    max_gpu_total = None
    models: List[str] = []
    for part in fields.get("TRES", "").split(","):
        part = part.strip()
        m = re.match(r"^gres/gpu(?::([^=]+))?=(\d+)$", part)
        if not m:
            continue
        model = m.group(1)
        count = int(m.group(2))
        max_gpu_total = count if max_gpu_total is None else max(max_gpu_total, count)
        if model:
            models.append(model.lower())

    if max_gpu_total is None:
        return None, sorted(set(models))

    total_nodes = parse_int_field(fields.get("TotalNodes", ""))
    if total_nodes is not None and total_nodes > 0:
        max_gpu = max(1, int(max_gpu_total / total_nodes))
    else:
        max_gpu = max_gpu_total

    return max_gpu, sorted(set(models))


def generate_partition_entry(fields: Dict[str, str], mem_buffer_gb: int) -> Dict[str, object]:
    entry: Dict[str, object] = {}

    runtime = slurm_time_to_minutes(fields.get("MaxTime", ""))
    if runtime is not None:
        entry["max_runtime"] = runtime

    mem_mb = parse_size_to_mb(fields.get("DefMemPerNode", ""))
    if mem_mb is None:
        mem_mb = parse_size_to_mb(fields.get("MaxMemPerNode", ""))
    if mem_mb is None:
        mem_mb = mem_per_node_from_tres_mb(fields)
    if mem_mb is not None:
        entry["max_mem_mb"] = apply_mem_buffer_mb(mem_mb, mem_buffer_gb)

    cpus = choose_cpus_per_task(fields)
    if cpus is not None:
        entry["max_cpus_per_task"] = cpus
        entry["max_threads"] = cpus

    entry["max_nodes"] = parse_max_nodes(fields)

    max_gpu, models = gpu_details(fields)
    if max_gpu is not None:
        entry["max_gpu"] = max_gpu
        if models:
            entry["available_gpu_models"] = models
        if cpus is not None and max_gpu > 0:
            entry["max_cpus_per_gpu"] = max(1, cpus // max_gpu)

    return entry


def read_scontrol_text(args: argparse.Namespace) -> str:
    if args.scontrol_text:
        return args.scontrol_text
    if args.scontrol_file:
        with open(args.scontrol_file, "r", encoding="utf-8") as fh:
            return fh.read()
    result = subprocess.run(["scontrol", "show", "partition", "-o"], check=True, capture_output=True, text=True)
    return result.stdout


def yaml_scalar(value: object) -> str:
    if isinstance(value, int):
        return str(value)
    if isinstance(value, list):
        return "[" + ", ".join(f'\"{v}\"' for v in value) + "]"
    return f'"{value}"'


def minutes_to_human(minutes: int) -> str:
    if minutes % (24 * 60) == 0:
        d = minutes // (24 * 60)
        return f"{d} day" + ("s" if d != 1 else "")
    if minutes % 60 == 0:
        h = minutes // 60
        return f"{h} hour" + ("s" if h != 1 else "")
    return f"{minutes} min"


def mem_mb_to_human(mem_mb: int) -> str:
    if mem_mb % 1024 == 0:
        return f"{mem_mb // 1024} GB"
    return f"{mem_mb / 1024:.1f} GB"


def inline_hint(key: str, value: object) -> str:
    if key == "max_runtime" and isinstance(value, int):
        return f"  # {minutes_to_human(value)}"
    if key == "max_mem_mb" and isinstance(value, int):
        return f"  # {mem_mb_to_human(value)}"
    return ""


def auto_comment(name: str, entry: Dict[str, object], raw_fields: Dict[str, str]) -> str:
    parts: List[str] = []
    lname = name.lower()

    if "gpu" in lname or "max_gpu" in entry:
        c = entry.get("max_gpu")
        models = entry.get("available_gpu_models")
        if isinstance(c, int):
            if isinstance(models, list) and models:
                parts.append(f"GPU partition ({c} GPU; {','.join(str(x) for x in models)})")
            else:
                parts.append(f"GPU partition ({c} GPU)")
        else:
            parts.append("GPU partition")
    elif "bigmem" in lname:
        parts.append("High-memory partition")
    elif "requeue" in lname:
        parts.append("Requeue partition")
    elif "test" in lname:
        parts.append("Test partition")
    elif "intermediate" in lname:
        parts.append("Intermediate partition")
    elif lname == "unrestricted":
        parts.append("Unrestricted partition")
    else:
        parts.append("Compute partition")

    runtime = entry.get("max_runtime")
    if isinstance(runtime, int):
        parts.append(f"{minutes_to_human(runtime)} max runtime")
    elif raw_fields.get("MaxTime", "").upper() in {"UNLIMITED", "INFINITE"}:
        parts.append("no time limit")

    cpus = entry.get("max_cpus_per_task")
    mem_mb = entry.get("max_mem_mb")
    res: List[str] = []
    if isinstance(cpus, int):
        res.append(f"{cpus} CPU")
    if isinstance(mem_mb, int):
        res.append(f"~{int(round(mem_mb / 1024))} GB RAM")
    if res:
        parts.append(" / ".join(res))

    return " - ".join(parts)


def resolve_comments(
    mode: str,
    names: List[str],
    static_map: Dict[str, str],
    entries: Dict[str, Dict[str, object]],
    raw_fields_by_partition: Dict[str, Dict[str, str]],
) -> Dict[str, str]:
    resolved: Dict[str, str] = {}
    for name in names:
        static_comment = static_map.get(name, "")
        auto = auto_comment(name, entries[name], raw_fields_by_partition[name])
        if mode == "static":
            resolved[name] = static_comment
        elif mode == "auto":
            resolved[name] = auto
        else:  # hybrid
            resolved[name] = auto if auto else static_comment
    return resolved


def extract_partition_names(raw: str) -> List[str]:
    names: List[str] = []
    seen = set()
    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        fields = parse_scontrol_line(line)
        name = fields.get("PartitionName")
        if name and name not in seen:
            seen.add(name)
            names.append(name)
    return names


def apply_include_exclude(
    parsed_names: Set[str],
    include_names: List[str],
    exclude_names: List[str],
) -> Tuple[List[str], List[str]]:
    active = list(ACTIVE_PARTITIONS.keys())
    commented = list(COMMENTED_PARTITIONS.keys())

    for name in include_names:
        if name not in parsed_names:
            warn(f"--include partition not found in scontrol output: {name}")
            continue
        if name in commented:
            commented.remove(name)
            if name not in active:
                active.append(name)
            continue
        if name not in active:
            active.append(name)

    for name in exclude_names:
        if name not in parsed_names:
            warn(f"--exclude partition not found in scontrol output: {name}")
            continue
        if name in active:
            active.remove(name)
        if name not in commented:
            commented.append(name)

    return active, commented


def append_partition_block(lines: List[str], pname: str, comment: str, ent: Dict[str, object], commented: bool) -> None:
    pref = "  # " if commented else "  "
    subpref = "  #   " if commented else "    "

    if comment:
        lines.append(f"  # {comment}")

    lines.append(f"{pref}{pname}:")

    for key in KEY_ORDER:
        if key in ent:
            v = ent[key]
            lines.append(f"{subpref}{key}: {yaml_scalar(v)}{inline_hint(key, v)}")

    lines.append("")


def render_yaml(
    entries: Dict[str, Dict[str, object]],
    active_comments: Dict[str, str],
    commented_comments: Dict[str, str],
    active_names: List[str],
    commented_names: List[str],
) -> str:
    cmdline = " ".join(shlex.quote(arg) for arg in sys.argv)
    lines: List[str] = [
        "################################################################################",
        "# SLURM Partition Configuration for Snakemake Auto-Selection",
        "################################################################################",
        "#",
        "# This configuration enables automatic partition selection for Snakemake workflows",
        "# using the snakemake-slurm-executor plugin. The plugin will automatically choose",
        "# the most appropriate partition based on each job's resource requirements.",
        "#",
        "# Usage:",
        "#   snakemake --executor slurm --slurm-partition-config cannon-snakemake.yaml ...",
        "#",
        "# How it works:",
        "#   - Jobs without explicit slurm_partition resources will be automatically assigned",
        "#   - The plugin scores each partition based on how well it matches job requirements",
        "#   - Higher utilization scores are preferred (e.g., 8 CPUs fits better on 16-CPU",
        "#     partition than 64-CPU partition)",
        "#   - Jobs explicitly specifying slurm_partition, either within the rule or with a",
        "#     workflow profile, will bypass auto-selection",
        "#",
        "# Partition Priority Strategy:",
        "#   - Short jobs (<3 days): Prefer 'shared' or 'sapphire' for standard compute",
        "#   - Long jobs (>3 days): Auto-select 'intermediate' or 'bigmem_intermediate'",
        "#   - High memory jobs: Auto-select 'bigmem' or 'bigmem_intermediate'",
        "#   - GPU jobs: Auto-select 'gpu' or 'gpu_h200' based on requirements",
        "#",
        "# Notes:",
        "#   - Test partitions are commented out due to strict per-user limits",
        "#   - Requeue partitions are commented out due to preemption risks",
        "#   - All time limits are specified in minutes",
        "#   - Memory values are in MB",
        "#   - A memory safety buffer (see --mem-buffer-gb) is subtracted from max_mem_mb",
        "#   - Comment mode is configurable (static/auto/hybrid)",
        "#",
        "# Cluster Information:",
        "#   - Facility:      Harvard University FAS Research Computing and FAS Informatics",
        "#   - Cluster Name:  Cannon",
        "#   - Documentation: https://docs.rc.fas.harvard.edu/",
        "#",
        "# Plugin documentation:",
        "#   - https://snakemake.github.io/snakemake-plugin-catalog/plugins/executor/slurm.html",
        "#   - https://github.com/snakemake/snakemake-executor-plugin-slurm/blob/main/docs/further.md",
        "#",
        "# Generated from scontrol show partition -o on " + dt.datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "# Command: " + cmdline,
        "################################################################################",
        "",
        "partitions:",
    ]

    for pname in active_names:
        append_partition_block(lines, pname, active_comments.get(pname, ""), entries[pname], commented=False)

    lines.append("################################################################################")
    lines.append("")

    # Keep same grouping style as original config where possible.
    rendered: Set[str] = set()
    for pname in ["test", "gpu_test"]:
        if pname in commented_names:
            append_partition_block(lines, pname, commented_comments.get(pname, ""), entries[pname], commented=True)
            rendered.add(pname)

    requeue_present = [p for p in ["serial_requeue", "gpu_requeue"] if p in commented_names]
    if requeue_present:
        lines.append("  # Requeue partitions (varying resources - use conservative estimates or omit)")
        for pname in requeue_present:
            append_partition_block(lines, pname, commented_comments.get(pname, ""), entries[pname], commented=True)
            rendered.add(pname)

    if "remoteviz" in commented_names:
        append_partition_block(lines, "remoteviz", commented_comments.get("remoteviz", ""), entries["remoteviz"], commented=True)
        rendered.add("remoteviz")

    for pname in commented_names:
        if pname in rendered:
            continue
        append_partition_block(lines, pname, commented_comments.get(pname, ""), entries[pname], commented=True)

    lines.append("################################################################################")
    return "\n".join(lines) + "\n"


def format_table(rows: List[List[str]], headers: List[str]) -> str:
    widths = [len(h) for h in headers]
    for row in rows:
        for i, cell in enumerate(row):
            widths[i] = max(widths[i], len(cell))

    def fmt(row: List[str]) -> str:
        return "  ".join(cell.ljust(widths[i]) for i, cell in enumerate(row))

    out: List[str] = []
    out.append(fmt(headers))
    out.append("  ".join("-" * w for w in widths))
    for row in rows:
        out.append(fmt(row))
    return "\n".join(out)


def selected_label(name: str, active_names: List[str], commented_names: List[str]) -> str:
    if name in active_names:
        return "active"
    if name in commented_names:
        return "commented"
    return "no"


def gpu_per_node(entry: Dict[str, object]) -> str:
    g = entry.get("max_gpu")
    return str(g) if isinstance(g, int) else "-"


def print_partition_table(
    all_names: List[str],
    entries: Dict[str, Dict[str, object]],
    active_names: List[str],
    commented_names: List[str],
) -> None:
    headers = [
        "partition",
        "selected",
        "runtime_max",
        "cpus_per_node",
        "max_nodes",
        "mem_per_node_mb",
        "mem_per_node",
        "gpu_per_node",
    ]
    rows: List[List[str]] = []

    for name in all_names:
        entry = entries.get(name, {})
        rt = entry.get("max_runtime")
        runtime_txt = minutes_to_human(rt) if isinstance(rt, int) else "-"
        cpus_txt = str(entry.get("max_cpus_per_task")) if isinstance(entry.get("max_cpus_per_task"), int) else "-"
        nodes_txt = str(entry.get("max_nodes")) if isinstance(entry.get("max_nodes"), int) else "-"
        mem_mb = entry.get("max_mem_mb")
        mem_mb_txt = str(mem_mb) if isinstance(mem_mb, int) else "-"
        mem_h_txt = mem_mb_to_human(mem_mb) if isinstance(mem_mb, int) else "-"
        gpu_txt = gpu_per_node(entry)
        rows.append([
            name,
            selected_label(name, active_names, commented_names),
            runtime_txt,
            cpus_txt,
            nodes_txt,
            mem_mb_txt,
            mem_h_txt,
            gpu_txt,
        ])

    print(format_table(rows, headers))


def print_partition_debug(name: str, fields: Dict[str, str], entry: Dict[str, object], mem_buffer_gb: int) -> None:
    print(f"partition: {name}")
    print("raw_fields:")
    keys = [
        "MaxTime",
        "DefMemPerNode",
        "MaxMemPerNode",
        "TotalCPUs",
        "TotalNodes",
        "MaxCPUsPerNode",
        "MaxNodes",
        "TRES",
    ]
    for k in keys:
        print(f"  {k}: {fields.get(k, '(missing)')}")

    mem_source = "none"
    if parse_size_to_mb(fields.get("DefMemPerNode", "")) is not None:
        mem_source = "DefMemPerNode"
    elif parse_size_to_mb(fields.get("MaxMemPerNode", "")) is not None:
        mem_source = "MaxMemPerNode"
    elif mem_per_node_from_tres_mb(fields) is not None:
        mem_source = "TRES[mem] / TotalNodes"

    raw_maxnodes = fields.get("MaxNodes", "")
    node_source = "MaxNodes"
    parsed_raw_maxnodes = None
    if raw_maxnodes:
        rv = raw_maxnodes.split("-", 1)[1] if "-" in raw_maxnodes else raw_maxnodes
        parsed_raw_maxnodes = parse_int_field(rv)
    if parsed_raw_maxnodes is None:
        if parse_int_field(fields.get("TotalNodes", "")) is not None:
            node_source = "TotalNodes fallback"
        else:
            node_source = "final fallback (1)"

    gpu_source = "none"
    if any(part.startswith("gres/gpu") for part in fields.get("TRES", "").split(",")):
        gpu_source = "TRES[gres/gpu] per-node"

    print("derived_entry:")
    for k in KEY_ORDER:
        if k in entry:
            print(f"  {k}: {entry[k]}")

    print("derivation:")
    print(f"  max_runtime <- MaxTime")
    print(f"  max_mem_mb <- {mem_source} then -{mem_buffer_gb}GB buffer")
    print(f"  max_cpus_per_task/max_threads <- MaxCPUsPerNode or TotalCPUs/TotalNodes")
    print(f"  max_nodes <- {node_source}")
    print(f"  max_gpu/available_gpu_models <- {gpu_source}")


def main() -> int:
    args = parse_args()

    raw = read_scontrol_text(args)
    all_names = extract_partition_names(raw)

    entries: Dict[str, Dict[str, object]] = {}
    raw_fields_by_partition: Dict[str, Dict[str, str]] = {}

    for line in raw.splitlines():
        line = line.strip()
        if not line:
            continue
        fields = parse_scontrol_line(line)
        name = fields.get("PartitionName")
        if not name:
            continue
        raw_fields_by_partition[name] = fields
        entries[name] = generate_partition_entry(fields, args.mem_buffer_gb)

    parsed_names = set(entries.keys())
    include_names = parse_partition_selection(args.include)
    exclude_names = parse_partition_selection(args.exclude)
    active_names, commented_names = apply_include_exclude(parsed_names, include_names, exclude_names)

    missing_active = [p for p in active_names if p not in parsed_names]
    missing_commented = [p for p in commented_names if p not in parsed_names]
    for p in missing_active:
        warn(f"active partition missing from scontrol output; skipping: {p}")
    for p in missing_commented:
        warn(f"commented partition missing from scontrol output; skipping: {p}")

    active_names = [p for p in active_names if p in parsed_names]
    commented_names = [p for p in commented_names if p in parsed_names]

    if args.debug_partition:
        pname = args.debug_partition
        if pname not in entries:
            raise RuntimeError(f"Partition not found in scontrol output: {pname}")
        print_partition_debug(pname, raw_fields_by_partition[pname], entries[pname], args.mem_buffer_gb)
        return 0

    if args.list_partitions:
        if not all_names:
            raise RuntimeError("No partitions found in scontrol input")
        print_partition_table(all_names, entries, active_names, commented_names)
        return 0

    if not active_names:
        raise RuntimeError("No active partitions left after include/exclude and scontrol filtering")

    default_out = f"cannon-snakemake.generated-{dt.datetime.now().strftime('%Y%m%d-%H%M%S')}.yml"
    output_path = args.output or default_out

    protected = os.path.abspath("cannon-snakemake.yml")
    if os.path.abspath(output_path) == protected:
        raise ValueError("Refusing to write to cannon-snakemake.yml; choose a different --output")
    if os.path.exists(output_path) and not args.force:
        raise FileExistsError(f"Output already exists: {output_path}. Use a different --output or pass --force.")

    static_comments: Dict[str, str] = {}
    static_comments.update(ACTIVE_PARTITIONS)
    static_comments.update(COMMENTED_PARTITIONS)

    active_comments = resolve_comments(args.comment_mode, active_names, static_comments, entries, raw_fields_by_partition)
    commented_comments = resolve_comments(args.comment_mode, commented_names, static_comments, entries, raw_fields_by_partition)

    yaml_text = render_yaml(entries, active_comments, commented_comments, active_names, commented_names)
    with open(output_path, "w", encoding="utf-8") as fh:
        fh.write(yaml_text)

    print(
        f"Wrote {output_path} (parsed {len(entries)} partitions from scontrol; "
        f"active={len(active_names)} commented={len(commented_names)}; comment_mode={args.comment_mode})"
    )
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(1)
