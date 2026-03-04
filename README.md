# cannon-snakemake-cfg

Utilities and reference config for generating a Snakemake Slurm partition config on Cannon.

## Files

- `cannon-snakemake.yml`: reference/manual config file (kept as-is).
- `generate_snakemake_partition_config.py`: generator script that parses live Slurm partition metadata.

## What the Generator Does

`generate_snakemake_partition_config.py` reads partition info from:

- `scontrol show partition -o` (default), or
- a provided file/text snapshot.

It then writes a Snakemake partition config YAML with:

- active and commented partition blocks,
- computed runtime/CPU/memory/GPU limits,
- optional include/exclude partition overrides,
- optional auto/static comment styles,
- generation provenance in header comments (timestamp + command line).

Safety behavior:

- The script **refuses** to write to `cannon-snakemake.yml`.
- Existing output files are not overwritten unless `--force` is used.

## Requirements

- Python 3
- Slurm CLI available (`scontrol`) unless using `--scontrol-file` or `--scontrol-text`

## Quick Start

Generate from live Slurm data:

```bash
python generate_snakemake_partition_config.py
```

Generate to a specific file name (useful for stable references in scripts/profiles):

```bash
python generate_snakemake_partition_config.py --output cannon-snakemake.generated.latest.yml --force
```

## Options

| Option | Type | Default | Description |
|---|---|---|---|
| `--scontrol-file <path>` | input | none | Parse saved `scontrol show partition -o` output from file. |
| `--scontrol-text '<text>'` | input | none | Parse raw `scontrol show partition -o` text directly. |
| `--output <path>` | output | `cannon-snakemake.generated-<timestamp>.yml` | Output YAML path. |
| `--force` | flag | `false` | Overwrite output file if it already exists. |
| `--mem-buffer-gb <int>` | numeric | `15` | Subtract decimal GB from derived `max_mem_mb` as a safety buffer. |
| `--comment-mode static\|auto\|hybrid` | enum | `auto` | Partition comment source: static dict comments, generated comments, or generated with static fallback. |
| `--include <name[,name...]>` | repeatable list | none | Include/uncomment partitions; can also add extra partitions present in Slurm output. |
| `--exclude <name[,name...]>` | repeatable list | none | Exclude/comment-out partitions in generated output. |
| `--list-partitions` | flag | `false` | Print partition overview table and selection status, then exit. |
| `--debug-partition <name>` | input | none | Print raw fields + derivation details for one partition, then exit. |

Examples:

```bash
python generate_snakemake_partition_config.py --mem-buffer-gb 0
python generate_snakemake_partition_config.py --include holy-cow,holy-smokes
python generate_snakemake_partition_config.py --include test --exclude shared,gpu_h200
```

## Inspection / Debug Modes

### List partitions table

```bash
python generate_snakemake_partition_config.py --list-partitions
```

Shows partition overview columns such as:

- selection status (`active`, `commented`, `no`)
- runtime max
- CPUs per node
- max nodes
- memory per node (MB and human-readable)
- GPUs per node

### Debug one partition

```bash
python generate_snakemake_partition_config.py --debug-partition shared
```

Prints:

- raw fields from Slurm output used for derivation,
- derived config fields,
- derivation sources (for example memory from `TRES[mem]/TotalNodes`).

## Notes on Memory Differences vs Docs

Cluster docs may list nominal per-node memory (for example `184 GB`), while live Slurm accounting may produce a different derived value from `TRES` and node totals. This script uses live Slurm values, then applies `--mem-buffer-gb` (default `15`) unless changed.

## Typical Workflow

1. Inspect available partitions:

```bash
python generate_snakemake_partition_config.py --list-partitions
```

2. Generate config with desired include/exclude overlays:

```bash
python generate_snakemake_partition_config.py \
  --include holy-cow,holy-smokes \
  --exclude shared
```

Or write to a stable filename:

```bash
python generate_snakemake_partition_config.py \
  --include holy-cow,holy-smokes \
  --exclude shared \
  --output cannon-snakemake.generated.latest.yml --force
```

3. Point Snakemake at the generated file:

```bash
snakemake --executor slurm --slurm-partition-config <generated-file>.yml
```
