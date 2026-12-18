# cosmos_diarrhea

Epic Cosmos SlicerDicer measures for acute gastrointestinal illness: all-cause
diarrhea (ICD-10-CM A00-A09, R19.7), nausea and vomiting (ICD-10-CM R11.\*),
rotaviral enteritis (ICD-10-CM A08.0), cyclospora lab testing, and positive
rotavirus lab results across all encounter types, weekly (monthly for the
rotavirus lab measure) by state and (where available) age.

This is a dcf data source project, initialized with `dcf::dcf_add_source`.

```R
dcf_check()    # validate the project
dcf_process()  # run ingest.R
```

## Outputs

| File | Grain | Contents |
|---|---|---|
| `standard/data_weekly.csv.gz` | `geography` x `age` x `time` | ED encounters (diarrhea, nausea/vomiting, rotavirus, all-cause denominator) full-joined with all-encounter-type diarrhea and its denominator |
| `standard/weekly_tests.csv.gz` | `geography` x `time` | Cyclospora tests performed and positives, plus the all-ages diarrhea and total-encounter counts |
| `standard/rotavirus_tests_monthly.csv.gz` | `geography` x `time` (monthly) | Encounters (any type) with an abnormal rotavirus lab component, total encounters, and the percent |

`time` is the Saturday ending each Sunday-Saturday Epic week (weekly files) or
the last day of the month (monthly file). Partial weeks/months at the start and
end of an export's date range are dropped.

## Raw exports

Each subfolder of `raw/` holds exactly one password-protected SlicerDicer
crosstab; a sibling `.json` records the session metadata (session ID, date
range, export date) that produced the current `standard/` files.

| Folder | Session | Rows | Columns |
|---|---|---|---|
| `raw/staging_diarrhea_wide/` | 2889282 — "Number of ED Encounters by ED Diagnoses and Age at Time of Visit Range and State of Residence" (last export 2026-12-14) | Year, Week, State of Residence (any order; resolved by header label) | ED Diagnoses buckets (all-cause diarrhea A00-09 R19.7; Nausea and vomiting R11.\*; rotavirus A08.0; norovirus A08.11, parsed but not yet released; Total) x Age at Time of Visit |
| `raw/staging_diarrhea_all_encounters_weekly_wide/` | All encounter types, diarrhea | Year, Week, State of Residence | diarrhea; None of the above (dropped); Total x age |
| `raw/staging_cyclospora_weekly_wide/` | Cyclospora lab components | Year, Week, Abnormal Lab Components, State of Residence | cyclospora tests; Total |
| `raw/staging_rotavirus_tests_monthly/` | 2891846 — "Number of Encounters by (Abnormal) Lab Components and State of Residence and Diagnosis (Encounter)" (last export 2026-12-18) | Year, Month, State of Residence | (Abnormal) Lab Components (rotavirus; Total) x Diagnosis (Encounter) (Rotaviral enteritis A08.0; Total) |

Population base for the rotavirus lab sessions: **All Encounters**, Country of
Residence = United States of America.

Population base for the ED crosstab: **All ED Encounters**, Country of
Residence = United States of America.

## Updating

1. Re-run the SlicerDicer session, keeping the same rows and measures listed
   above, wait for the queued background session to finish (an early export is
   a "Sneak Peek" sample -- row 3 of the file says so -- with counts roughly
   1/80 of the full data), and export to `.xlsx`.
2. Drop the file into the matching `raw/staging_*` folder, **deleting the
   superseded export** — each `process_*()` function reads a single file per
   folder, and leaving two would double-count overlapping weeks.
3. Run `dcf::dcf_process('cosmos_diarrhea')` from the project root, or
   `setwd("data/cosmos_diarrhea"); source("ingest.R")`.

Prerequisites:

- `EPIC_XLSX_PASSWORD` set in `.Renviron` (`usethis::edit_r_environ()`) — the
  exports are password protected.
- `msoffcrypto-tool` installed for the Python on `PATH`
  (`python -m pip install msoffcrypto-tool`); `ingest.R` stops with the install
  command if it is missing.

### When the session structure changes

Column positions are resolved from the export's own header rows (row 12 =
outcome/bucket labels, row 13 = age labels, row 14 = id column headers, row 15+
= data), not hard-coded. The ED crosstab's buckets are matched by regex against
`ED_OUTCOME_PATTERNS` in `ingest.R`, and its three id columns (State of
Residence, Year, Week) are named by matching row 14 against `ED_ID_LABELS`, so
exports with either row order parse; an unrecognized or ambiguous label
**stops the run** rather than silently landing on the wrong measure or column.
Extend those maps when a bucket or row dimension is added or re-worded. The
rotavirus parser locates its header row by content, names id columns via the
same `ED_ID_LABELS`, matches the two column-label rows against
`ROTA_LAB_PATTERNS` / `ROTA_DX_PATTERNS`, and maps each lab x diagnosis
combination to a measure through `ROTA_MEASURES`.
The all-encounters and cyclospora parsers have their own
label handling in `process_diarrhea_all_encounters_weekly_wide()` and
`process_cyclospora_weekly_wide()`.

## Notes and caveats

- **Suppression.** Epic reports counts of 10 or fewer as `"10 or fewer"`. These
  are imputed as 5 and flagged in the matching `epic_suppressed_flag_*` column,
  which is computed before imputation. Percentages are computed from the imputed
  counts; where the *denominator* was suppressed (and so imputed as 5) the
  percentage is 100% by construction rather than by observation. This affects a
  small number of low-volume state/age/week cells in `epic_pct_ed_diarrhea` and
  `epic_pct_ed_vomiting` alike.
- **Overlapping diagnosis buckets.** The diarrhea (A00-A09, R19.7) and nausea/
  vomiting (R11.\*) buckets are not mutually exclusive — an encounter with both
  diagnoses is counted in both — so `epic_n_ed_diarrhea` and
  `epic_n_ed_vomiting` (and their percentages) must not be summed. Rotaviral
  enteritis (A08.0) lies inside the diarrhea range, so `epic_n_ed_rotavirus` is
  a subset of `epic_n_ed_diarrhea`. It is a rare coded diagnosis: most
  state/age/week cells are suppressed, so state-level rotavirus values are
  mostly the imputed 5 — use the flag.
- **Rotavirus lab results (monthly file).** `epic_n_rotavirus_abnormal_lab`
  counts encounters of any type with an abnormal rotavirus lab component (any
  diagnosis). The percent uses *all* encounters as the denominator, so it is a
  burden measure, not test positivity (the export has no tests-performed
  count). It is distinct from `epic_n_ed_rotavirus` (ED encounters with an
  A08.0 diagnosis, weekly, by age). About 45% of state-months are suppressed
  and imputed as 5 — use the `_suppressed_flag` columns. "(Abnormal) Lab
  Components" in the export means a positive result.
- **A08.0 columns not released.** The rotavirus session also splits each
  count by Diagnosis (Encounter) = A08.0. The parser recognizes those columns
  (`ROTA_MEASURES`) but only `ROTA_RELEASED` (the lab count and its
  denominator) is written: the all-encounter A08.0 count was suppressed in
  about 66% of state-months vs 45% for the lab count.
- **ED vs all encounter types.** `epic_*_ed_*` columns are restricted to
  emergency department encounters; `epic_n_all_diarrhea` and
  `epic_n_encounters_total_weekly` cover encounters of any type. The `ed_`
  prefix exists to keep the two denominators apart.
- **Separate export vintages.** The ED and all-encounters crosstabs are exported
  independently and can end on different weeks. They are combined with a full
  join on `(geography, age, time)`, so a week present in only one source keeps
  its values and gets `NA` for the other source's columns rather than being
  dropped. Export dates per output file are recorded in `process.json` under
  `vintages`.
- **Reporting lag.** The most recent week or two are understated as encounters
  continue to be recorded after export. `drop_lagged_weeks()` in `ingest.R`
  applies the same rule as `cosmos_resp_infections`: among the 4 most recent
  weeks per geography/age group, a week is dropped when its total ED encounter
  volume is below 50% of the median of the 4 weeks before that window. Weeks
  that are understated by less than that are kept.
- **Dropped rows.** Non-US geographies (territories, other countries) and
  catch-all rows are dropped in `map_state_to_geography()`; `"Total"` becomes
  geography `"00"`. The all-encounters crosstab's `"None of the above"` outcome
  block (redundant with Total minus diarrhea) and its `"No value"` age bucket
  (undocumented age, with no equivalent in the ED crosstab) are also dropped.
