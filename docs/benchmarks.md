# Benchmarks: pandas and polars

`benchmarks/run.py` measures how long Databroom takes, and how much memory it uses, with each engine. It measures
reading a CSV, a Parquet and an Excel file with `file_io.read_file`, and a typical pipeline run by `Broom`:

1. column names;
2. text cleaning of two columns;
3. missing amounts filled;
4. a filter;
5. a derived column;
6. duplicates;
7. a sort;
8. an aggregation stored as a dataset.

```bash
python benchmarks/run.py                       # 100,000, 1,000,000 and 5,000,000 rows
python benchmarks/run.py --rows 1000 10000 --append --out benchmarks/results/windows.json
python benchmarks/run.py --markdown benchmarks/results/windows.json   # these tables
```

How it measures:

- **Separate processes.** Each measurement runs in a new Python process, one after the other.
- **Time** is the best of the runs.
- **Memory** is the peak of the process minus its memory just before the measured work. For the pipeline, that is
  after reading the data, so the history and its states are included.
- **The data** is made up with a fixed seed: orders with an id, a customer, a city written in eight ways, an amount
  with 5% missing, a quantity, a date and a flag.
- **Excel** holds at most 1,048,576 rows, so it is measured up to 1M rows.
- **Memory guard.** A measurement that would need more than 70% of the free memory is skipped
  (`--memory-limit-gb` changes the limit). The need is estimated from the same measurement on fewer rows.

## Results

Measured on 2026-12-21 12:53: Windows 11 (build 22621), AMD Ryzen 5 5600G with Radeon Graphics, 12 logical CPUs, 15.8 GB of RAM; Python 3.11.1, pandas 2.3.3, polars 2.2.0, pyarrow 26.0.1, Databroom 0.9.3. Best of 3 to 5 runs.

**Reading a CSV file**

| Rows | File | pandas | polars | pandas memory | polars memory |
|---:|---:|---:|---:|---:|---:|
| 1,000 | 42 KB | 3 ms | 3 ms | 2 MB | 11 MB |
| 10,000 | 433 KB | 9 ms | 13 ms | 8 MB | 16 MB |
| 100,000 | 4.3 MB | 62 ms | 18 ms | 26 MB | 38 MB |
| 1,000,000 | 44.2 MB | 573 ms | 64 ms | 162 MB | 182 MB |
| 5,000,000 | 225.2 MB | 2.65 s | 177 ms | 799 MB | 722 MB |

**Reading a Parquet file**

| Rows | File | pandas | polars | pandas memory | polars memory |
|---:|---:|---:|---:|---:|---:|
| 1,000 | 14 KB | 3 ms | 2 ms | 9 MB | 11 MB |
| 10,000 | 106 KB | 5 ms | 2 ms | 17 MB | 13 MB |
| 100,000 | 843 KB | 18 ms | 8 ms | 41 MB | 27 MB |
| 1,000,000 | 7.9 MB | 132 ms | 24 ms | 205 MB | 138 MB |
| 5,000,000 | 39.1 MB | 598 ms | 70 ms | 610 MB | 429 MB |

**Reading an Excel file**

| Rows | File | pandas | polars | pandas memory | polars memory |
|---:|---:|---:|---:|---:|---:|
| 1,000 | 44 KB | 73 ms | 5 ms | 10 MB | 10 MB |
| 10,000 | 396 KB | 783 ms | 33 ms | 16 MB | 16 MB |
| 100,000 | 3.8 MB | 8.27 s | 324 ms | 69 MB | 70 MB |
| 1,000,000 | 37.9 MB | 84.78 s | 3.27 s | 607 MB | 595 MB |

**The typical pipeline (data read from Parquet)**

| Rows | File | pandas | polars | pandas memory | polars memory |
|---:|---:|---:|---:|---:|---:|
| 1,000 | 14 KB | 16 ms | 7 ms | 2 MB | 6 MB |
| 10,000 | 106 KB | 39 ms | 9 ms | 9 MB | 13 MB |
| 100,000 | 843 KB | 429 ms | 27 ms | 74 MB | 85 MB |
| 1,000,000 | 7.9 MB | 3.99 s | 249 ms | 719 MB | 497 MB |
| 5,000,000 | 39.1 MB | skipped | 1.32 s | - | 1,787 MB |

Notes:

- These measurements ran on the 1.0 development code; the package metadata still said 0.9.3.
- **Skipped:** the pandas pipeline with 5,000,000 rows. It would have needed about 4.4 GB, and the machine had 4.9 GB
  free while other programs ran. On a machine with more free memory:
  `python benchmarks/run.py --rows 5000000 --cases pipeline --engines pandas --append --out <results>`.
- **The polars pipeline with 5,000,000 rows** ran with `--memory-limit-gb 3.5`. Its estimate (3.3 GB) was just
  above the default limit, and it used 1.8 GB.
- **pandas reads Excel with openpyxl and polars with fastexcel (calamine).** That is where the difference is largest:
  20 to 25 times, at every size.

## Workflows

`python benchmarks/workflows.py` (some minutes; `--only cases` or `--only limits`, one of its two parts) measures
workflows (docs/workflows.md) on made-up loans, one in twenty repeated, and a client for every ten of them, read from
Parquet. *Linear* removes duplicates, filters and adds up by client. *Branches* cleans loans and clients apart, joins
them, and from there gives the total by segment and a validation. Each time is the best of 3, on 2026-12-23 with the
1.0.2 development code, Python 3.11.1, pandas 2.3.3 and Windows, on the machine of the tables above.

| Loans | Case | pandas | polars | Computed | Cache (pandas / polars) |
|---:|---|---:|---:|---:|---:|
| 100,000 | linear, preview | 14 ms | 11 ms | 5 of 5 | 0 / 0 MB |
| 100,000 | linear, full | 46 ms | 20 ms | 5 of 5 | 7 / 7 MB |
| 100,000 | branches, preview | 39 ms | 21 ms | 10 of 10 | 0 / 0 MB |
| 100,000 | branches, full | 179 ms | 38 ms | 10 of 10 | 23 / 9 MB |
| 100,000 | branches, nothing changed | 6 ms | 5 ms | 2 of 10 | 23 / 9 MB |
| 100,000 | branches, the last step changed | 20 ms | 8 ms | 3 of 10 | 23 / 9 MB |
| 100,000 | branches, a step of the loans changed | 146 ms | 28 ms | 6 of 10 | 40 / 14 MB |
| 1,000,000 | linear, preview | 33 ms | 15 ms | 5 of 5 | 0 / 0 MB |
| 1,000,000 | linear, full | 342 ms | 123 ms | 5 of 5 | 66 / 66 MB |
| 1,000,000 | branches, preview | 58 ms | 26 ms | 10 of 10 | 0 / 0 MB |
| 1,000,000 | branches, full | 1,837 ms | 266 ms | 10 of 10 | 229 / 107 MB |
| 1,000,000 | branches, nothing changed | 9 ms | 9 ms | 2 of 10 | 229 / 107 MB |
| 1,000,000 | branches, the last step changed | 108 ms | 13 ms | 3 of 10 | 229 / 107 MB |
| 1,000,000 | branches, a step of the loans changed | 1,538 ms | 169 ms | 6 of 10 | 399 / 164 MB |

*Computed* counts the nodes not taken from the cache; the two outputs always count, and only pass on what they receive.
When a step of the loans changes, the clients are not read or cleaned again: most of what remains is the join, which is
also most of the first run. The cache is the size of the tables it holds, with the columns that several of them share
counted once, and keeps the results of before a change until it needs the room.

### Limits

The rest is with 1,000,000 loans.

**Branches at the same time.** The time of a complete run with nothing in the cache, by how many nodes run at once.
*Four branches of a table* sort and add up the same loans, once without the repeated ones; *four CSV files* are read,
cleaned and added up apart.

| At once | joined branches, pandas | joined branches, polars | four branches of a table, pandas | four branches of a table, polars | four CSV files, pandas | four CSV files, polars |
|---:|---:|---:|---:|---:|---:|---:|
| 1 | 2,047 ms | 401 ms | 1,139 ms | 321 ms | 2,009 ms | 645 ms |
| 2 | 2,214 ms | 310 ms | 776 ms | 268 ms | 1,182 ms | 487 ms |
| 4 | 2,249 ms | 285 ms | 727 ms | 261 ms | 849 ms | 453 ms |

It helps where there is separate work to do. When one step takes most of the time, as the join of the first graph, there
is nothing to run beside it, and pandas can even take a little longer. polars already uses every core for one node, so it
gains less. From two to four at once the gain is small, and there are more tables in memory at the same time: two is the
default.

**A cache without room for everything.** Fifteen edits in a row, by turns of the last step and of a step of the loans, with
room for a part of what the whole session would keep. The usual rule (the result used longest ago goes first) against
the one of `MemoryCache` (what takes the least time to have again, for the memory it uses). The median of 3 sessions.

| Room for | Engine | Least recently used | By what it saves |
|---:|---|---:|---:|
| 50% (284 MB) | pandas | 7.00 s, 23 computed | 8.75 s, 32 computed |
| 25% (142 MB) | pandas | 18.44 s, 85 computed | 13.59 s, 59 computed |
| 50% (111 MB) | polars | 1.01 s, 28 computed | 0.79 s, 23 computed |
| 25% (55 MB) | polars | 1.41 s, 45 computed | 1.36 s, 41 computed |

With little room it saves a quarter of the time in pandas. It is not always better: with half of the room, pandas was
faster with the usual rule. Counting also how many times each result was used, as some caches do, made it worse than the
usual rule in several cases, so it is not counted.

**Results on disk.** The graph with branches: computed, computed with every result written (`cache_policy: "disk"`), and in
another session, after its last step changed.

| Engine | Computed | Computed and written | After closing, from the disk | On disk |
|---|---:|---:|---:|---:|
| pandas | 1,790 ms | 2,779 ms | 447 ms | 27 MB |
| polars | 252 ms | 435 ms | 44 ms | 18 MB |

Writing all of it takes from half to three quarters of what computing it did, which is why by default only what would take 2 seconds or more
to have again is written.

**Memory of a run.** The most a new process takes to run the four branches of a table, one at a time.

| Engine | Peak keeping every table | Peak keeping the results |
|---|---:|---:|
| pandas | 397 MB | 267 MB |
| polars | 515 MB | 358 MB |

With `keep="results"`, as in the command line and Databroom GUI, a table is let go when the last node that uses it is
done.

## What the automatic engine does

With `engine="auto"` (the default of `Broom.from_file`, `read_file`, the CLI and Databroom GUI):

- **Excel files open with polars**, whatever their size (since 1.0). With 10,000 rows pandas took 0.8 s and polars
  0.03 s; with 100,000 rows, 8.3 s and 0.3 s.
- **Other files** open with polars from 50 MB, and with pandas below that. For Parquet, the size that counts is the
  data's size in memory, not the compressed file's. Change the threshold with `polars_threshold_mb=`,
  `--polars-threshold-mb` or the `DATABROOM_POLARS_THRESHOLD_MB` environment variable.
- **When polars cannot read a file**, pandas reads it, and `load_report` says so.

Polars was faster in every measurement from 10,000 rows on, with similar or lower memory. With 1,000 rows both engines
take milliseconds. The 50 MB threshold stays for CSV, JSON and Parquet: below it the difference is under a second for
reading, and pandas keeps your own functions written for pandas from being converted.

Both engines give the same results (docs/engines.md), so the engine changes only the time and the memory.
