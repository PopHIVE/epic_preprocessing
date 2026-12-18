# =============================================================================
# Epic Cosmos Diarrhea Data Ingestion
# Source: Epic SlicerDicer exports - ED visits for all-cause diarrhea
#         (ICD-10: A00-09, R19.7), weekly, by state and age
# =============================================================================

library(tidyverse)
library(dcf)
library(openxlsx2)

# Check that msoffcrypto-tool is available (required for decrypting password-protected xlsx files)
msoffcrypto_check <- system(
  paste(Sys.which("python"), "-c \"import msoffcrypto\""),
  ignore.stdout = TRUE, ignore.stderr = TRUE
)
if (msoffcrypto_check != 0) {
  stop(
    "Python package 'msoffcrypto-tool' is required but not installed.\n",
    "Install it with: python -m pip install msoffcrypto-tool"
  )
}

# Load FIPS lookup
all_fips <- vroom::vroom('https://github.com/PopHIVE/Ingest/raw/refs/heads/main/resources/all_fips.csv.gz')

state_fips_lookup <- all_fips %>%
  filter(nchar(geography) == 2) %>%
  select(geography, geography_name)

# =============================================================================
# Shared helpers
# =============================================================================
# All of the raw exports below are Epic SlicerDicer crosstabs: password-
# protected xlsx files with a 9-row metadata header, a blank row or two, then
# a wide table of state/time x measure counts. These helpers factor out the
# steps that are identical across every crosstab, leaving only the
# layout-specific column parsing in each process_*() function below.
# =============================================================================

parse_week_range <- function(week_str, year_str) {
  year1 <- as.integer(stringr::str_extract(year_str, "^\\d{4}"))
  year2 <- as.integer(stringr::str_extract(year_str, "\\d{4}$"))
  is_cross_year <- year1 != year2

  start_match <- stringr::str_match(
    week_str, "^(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\\s+(\\d+)"
  )
  start_month_num <- match(start_match[, 2], month.abb)
  start_day <- as.integer(start_match[, 3])

  end_match <- stringr::str_match(
    week_str, "(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\\s+(\\d+)\\s*$"
  )
  end_month_num <- match(end_match[, 2], month.abb)
  end_day <- as.integer(end_match[, 3])

  start_year <- ifelse(is_cross_year & start_month_num == 12, year1, year2)
  end_year   <- ifelse(is_cross_year & end_month_num == 12, year1, year2)

  start_date <- as.Date(paste(start_year, start_month_num, start_day, sep = "-"))
  end_date   <- as.Date(paste(end_year, end_month_num, end_day, sep = "-"))
  n_days <- as.integer(end_date - start_date) + 1L

  list(start_date = start_date, end_date = end_date, n_days = n_days)
}

# Flag and remove recent weeks with a likely reporting lag (same rule as
# cosmos_resp_infections/ingest.R). Among the 4 most recent weeks per
# geography/age group, drop any week where total encounter volume
# (`volume_col`) fell more than 50% vs. a stable baseline (the median of the
# 4 weeks before that window) -- a sign of incomplete/still-arriving Epic
# Cosmos data, not a real decline. Using a fixed baseline (rather than the
# immediately prior week) ensures weeks that stay low after an initial drop
# keep getting flagged, instead of only the first week of the decline.
drop_lagged_weeks <- function(data, volume_col) {
  data %>%
    group_by(geography, age) %>%
    mutate(
      week_rank = dplyr::min_rank(dplyr::desc(time)),
      baseline = median(.data[[volume_col]][week_rank %in% 5:8], na.rm = TRUE),
      remove = if_else(
        week_rank <= 4 &
          !is.na(baseline) &
          .data[[volume_col]] < 0.5 * baseline,
        1, 0
      )
    ) %>%
    filter(remove != 1) %>%
    select(-remove, -week_rank, -baseline) %>%
    ungroup()
}

# Epic's weekly buckets are Sunday-Saturday spans, matching the project's
# Saturday-end-of-week convention. Partial weeks (<7 days) at the start/end
# of the exported date range are dropped.
filter_full_weeks <- function(data, week_col, year_col) {
  parsed <- parse_week_range(data[[week_col]], data[[year_col]])
  data %>%
    mutate(time = parsed$end_date, n_days = parsed$n_days) %>%
    filter(n_days == 7) %>%
    select(-n_days)
}

# Decrypt a password-protected SlicerDicer xlsx export, load its raw grid
# (as character, blanks instead of NA), and pull the 9-field metadata block
# out of rows 1-9.
load_slicerdicer_xlsx <- function(file, password) {
  decrypted_file <- tempfile(fileext = ".xlsx")
  cmd <- sprintf(
    'python -m msoffcrypto -p "%s" "%s" "%s"',
    password, normalizePath(file, winslash = "/"), decrypted_file
  )
  status <- system(cmd)
  if (status != 0) stop("Failed to decrypt: ", file)

  wb <- openxlsx2::wb_load(decrypted_file)
  all_rows <- openxlsx2::wb_to_df(
    wb, sheet = 1, col_names = FALSE,
    skip_empty_rows = FALSE, skip_empty_cols = FALSE
  )
  if (file.exists(decrypted_file)) unlink(decrypted_file)

  all_rows <- as.data.frame(
    lapply(all_rows, function(x) {
      x <- as.character(x)
      x[is.na(x)] <- ""
      x
    }),
    stringsAsFactors = FALSE
  )

  meta_fields <- c(
    "Session Title", "Session ID", "Data Model", "Population Base",
    "Population Criteria Filters", "Session Date Range", "Measure",
    "Export User", "Date of Export"
  )
  meta <- list(
    file = file,
    md5 = unname(tools::md5sum(file)),
    date_processed = as.character(Sys.time())
  )
  for (i in seq_along(meta_fields)) {
    meta[[meta_fields[i]]] <- trimws(as.character(all_rows[i, 2]))
  }

  list(all_rows = all_rows, meta = meta)
}

# Epic suppresses counts <= 10 as the string "10 or fewer"; these are
# imputed as 5 in `value` and flagged via `suppressed`.
is_suppressed <- function(val) trimws(val) == "10 or fewer"

unsuppress_value <- function(val) {
  val <- trimws(val)
  suppressWarnings(as.numeric(ifelse(val == "10 or fewer", "5", val)))
}

# Raw ages use exclusive upper bounds ("< 5", "< 18", etc.), so subtract 1
# from the upper bound to get inclusive ranges: 1-4, 5-17, 18-49, 50-64
standardize_age_labels <- function(age) {
  age <- trimws(age)
  age <- stringr::str_replace(age, "^Less than\\s+(\\d+)(?:\\s+Years?)?$", "<\\1 Years")
  age <- stringr::str_replace(age, "^(\\d+)\\s+(?:Years\\s+)?or more$", "\\1+ Years")
  m <- stringr::str_match(age, "^[^0-9]*?(\\d+)\\s+and\\s+<\\s*(\\d+)(?:\\s*Years?)?$")
  lower <- m[, 2]
  upper <- as.character(as.integer(m[, 3]) - 1L)
  ifelse(!is.na(lower), paste0(lower, "-", upper, " Years"), age)
}

# Classify `state_name` as a US state/DC or the "Total" (national) row, drop
# everything else (territories, other countries, catch-all rows), then join
# to FIPS via `geography_name` ("Total" -> "United States").
map_state_to_geography <- function(data, state_col = "state_name") {
  valid_states <- c(state.name, "District of Columbia")

  data %>%
    mutate(
      state_clean = case_when(
        grepl("^Total", .data[[state_col]]) ~ "Total",
        .data[[state_col]] %in% valid_states ~ .data[[state_col]],
        TRUE ~ NA_character_
      )
    ) %>%
    filter(!is.na(state_clean)) %>%
    mutate(geography_name = ifelse(state_clean == "Total", "United States", state_clean)) %>%
    left_join(state_fips_lookup, by = "geography_name") %>%
    filter(!is.na(geography)) %>%
    select(-any_of(c(state_col, "state_clean", "geography_name")))
}

# Pull a single suppression-coded measure column (e.g. "v_diarrhea") out of a
# wide data_raw frame into long (state_name, time, measure, value, suppressed).
extract_measure <- function(data, val_col, measure_name) {
  data %>%
    mutate(
      value = unsuppress_value(.data[[val_col]]),
      suppressed = is_suppressed(.data[[val_col]]),
      measure = measure_name
    ) %>%
    select(state_name, time, measure, value, suppressed)
}

# Cyclospora crosstab: "Cyclospora abnormal" gives positives, "Total" gives
# both tests performed (v_tested) and the population denominator (v_total).
extract_cyclospora_measures <- function(data_raw, total_measure_name) {
  bind_rows(
    data_raw %>% filter(abn_lab == "Cyclospora abnormal") %>%
      extract_measure("v_tested", "cyclospora_positive"),
    data_raw %>% filter(abn_lab == "Total") %>%
      extract_measure("v_tested", "cyclospora_tested"),
    data_raw %>% filter(abn_lab == "Total") %>%
      extract_measure("v_total", total_measure_name)
  )
}

# Pivot a standardized long table (one row per group x category) into wide
# value + suppressed-flag columns, joined on the grouping columns.
pivot_epic_measures <- function(data_long, group_cols, category_col, value_fn = sum) {
  value_wide <- data_long %>%
    select(all_of(group_cols), value, category = all_of(category_col)) %>%
    pivot_wider(names_from = category, values_from = value, values_fn = value_fn)

  suppressed_wide <- data_long %>%
    mutate(
      category = paste0("suppressed_flag_", .data[[category_col]]),
      suppressed = as.integer(suppressed)
    ) %>%
    select(all_of(group_cols), category, suppressed) %>%
    pivot_wider(names_from = category, values_from = suppressed, values_fn = max)

  value_wide %>% left_join(suppressed_wide, by = group_cols)
}

write_metadata_json <- function(results, path) {
  jsonlite::write_json(
    lapply(results, `[[`, "metadata"),
    path,
    auto_unbox = TRUE,
    pretty = TRUE
  )
}

# =============================================================================
# 1. Process wide-format ED diarrhea files from raw/staging_diarrhea_wide/
# =============================================================================
# Layout: outcome blocks (diarrhea, nausea and vomiting, Total) across columns,
# each block spanning 7 age columns. Rows are one per (State of Residence,
# Year, Week/Month).
# Row 12: outcome labels (fill rightward, one label per block)
# Row 13: age labels (one per column, repeats within each block)
# Row 14: id column headers (State of Residence, Year, Week or Month)
# Row 15+: data rows (state and year fill down, week/month per row)
# =============================================================================

# The ED Diagnoses buckets expected in row 12, matched as regexes against the
# raw labels ("all-cause diarrhea A00-09 R19.7", "Nausea and vomiting(
# ICD-10-CM: R11.* )", "Acute gastroenteropathy due to Norwalk agent(
# ICD-10-CM: A08.11 )", "Rotaviral enteritis( ICD-10-CM: A08.0 )", "Total:
# ..."). Patterns deliberately key off the stable part of each label so a
# re-worded bucket still matches. SlicerDicer sessions gain and rename buckets
# over time, so an unrecognized or ambiguous label stops the run instead of
# silently landing on the wrong measure -- extend this map when the session
# changes. norovirus and rotavirus buckets were added 2026-09.
ED_OUTCOME_PATTERNS <- c(
  all_encounters = "^Total",
  diarrhea       = "diarrhea",
  vomiting       = "[Nn]ausea and vomiting",
  norovirus      = "Norwalk",
  rotavirus      = "Rotaviral"
)

# Row-14 id column headers of the ED crosstab, mapped to standard names. The
# row-dimension order drifts between SlicerDicer sessions (the 2026-10-08
# export was State / Year / Week; the 2026-10-23 export is Year / Week / State),
# so the id columns are named by header label rather than by position. An
# unrecognized header stops the run -- extend this map if the session gains or
# renames a row dimension.
ED_ID_LABELS <- c(
  "State of Residence" = "state_name",
  "Year"               = "year_raw",
  "Week"               = "time_raw",
  "Month"              = "time_raw"
)

match_outcome_labels <- function(labels, patterns) {
  uniq <- unique(labels)
  mapped <- vapply(uniq, function(lbl) {
    hit <- names(patterns)[vapply(patterns, function(p) grepl(p, lbl), logical(1))]
    if (length(hit) != 1L) {
      stop(
        sprintf(
          "Unrecognized or ambiguous ED Diagnoses bucket in export: '%s' (matched %d pattern%s). Update ED_OUTCOME_PATTERNS in ingest.R.",
          lbl, length(hit), if (length(hit) == 1L) "" else "s"
        ),
        call. = FALSE
      )
    }
    hit
  }, character(1))
  unname(mapped[match(labels, uniq)])
}

process_diarrhea_wide <- function(file, granularity, password = NULL) {
  message("Processing ", granularity, " file: ", basename(file))

  loaded <- load_slicerdicer_xlsx(file, password)
  all_rows <- loaded$all_rows
  meta <- loaded$meta

  row12 <- as.character(all_rows[12, ])
  row13 <- as.character(all_rows[13, ])
  row14 <- as.character(all_rows[14, ])

  n_cols <- ncol(all_rows)
  id_cols <- 3L

  # --- Resolve the id columns from the row-14 header labels ---
  id_raw <- trimws(row14[seq_len(id_cols)])
  id_std <- unname(ED_ID_LABELS[id_raw])
  if (any(is.na(id_std)) || anyDuplicated(id_std) > 0) {
    stop(
      "Unrecognized id column header(s) in row 14 of ", basename(file), ": ",
      paste(sprintf("'%s'", id_raw), collapse = ", "),
      ". Update ED_ID_LABELS in ingest.R.",
      call. = FALSE
    )
  }
  message("  Row dimensions: ", paste(id_raw, collapse = " / "))

  # --- Fill outcome labels rightward within the value columns ---
  outcome_raw <- row12[(id_cols + 1):n_cols]
  outcome_raw[outcome_raw == ""] <- NA
  outcome_raw <- zoo::na.locf(outcome_raw, na.rm = FALSE)
  outcome_std <- match_outcome_labels(outcome_raw, ED_OUTCOME_PATTERNS)

  message(
    "  ED Diagnoses blocks found: ",
    paste(unique(outcome_std), collapse = ", ")
  )

  age_raw <- trimws(row13[(id_cols + 1):n_cols])

  col_meta <- data.frame(
    col_idx = (id_cols + 1):n_cols,
    outcome = outcome_std,
    age_raw = age_raw,
    stringsAsFactors = FALSE
  )

  # --- Data rows (row 15 onward) ---
  data_raw <- all_rows[15:nrow(all_rows), , drop = FALSE]
  colnames(data_raw) <- c(id_std, paste0("v", (id_cols + 1):n_cols))
  rownames(data_raw) <- NULL

  # Fill all id columns down: outer dimensions are only filled on the first
  # row of each group (blank = same as above); the innermost is never blank
  data_raw$state_name[data_raw$state_name == ""] <- NA
  data_raw$year_raw[data_raw$year_raw == ""] <- NA
  data_raw$time_raw[data_raw$time_raw == ""] <- NA
  data_raw <- tidyr::fill(data_raw, state_name, year_raw, time_raw, .direction = "down")

  data_long <- data_raw %>%
    tidyr::pivot_longer(
      cols = starts_with("v"),
      names_to = "col_name",
      values_to = "val"
    ) %>%
    mutate(col_idx = as.integer(sub("v", "", col_name))) %>%
    left_join(col_meta, by = "col_idx")

  # Norovirus and rotavirus buckets were added to this crosstab in the 2026-09
  # export. Rotavirus is released as a standard measure (2026-12); norovirus
  # is still recognized by ED_OUTCOME_PATTERNS (so an unrecognized-bucket
  # error isn't raised) but not yet surfaced -- drop it here rather than
  # adding it to build_standard_table.
  n_dropped <- sum(data_long$outcome == "norovirus")
  if (n_dropped > 0) {
    message("  Dropping ", n_dropped, " row(s) from unreleased norovirus bucket")
    data_long <- data_long %>% filter(outcome != "norovirus")
  }

  if (granularity == "week") {
    data_long <- filter_full_weeks(data_long, "time_raw", "year_raw")
  } else {
    # Monthly: keep only rows where the time label is a full 3-letter month
    # abbreviation (partial start/end months use day numbers/ranges instead)
    data_long <- data_long %>%
      filter(time_raw %in% month.abb) %>%
      mutate(
        month_num = match(time_raw, month.abb),
        year_num = as.integer(year_raw),
        time = lubridate::ceiling_date(
          as.Date(paste(year_num, month_num, "01", sep = "-")), "month"
        ) - lubridate::days(1)
      ) %>%
      select(-month_num, -year_num)
  }

  data_long <- data_long %>%
    mutate(
      value = unsuppress_value(val),
      suppressed = is_suppressed(val)
    ) %>%
    select(state_name, age_raw, outcome, time, value, suppressed)

  return(list(data = data_long, metadata = meta))
}

xlsx_password <- Sys.getenv("EPIC_XLSX_PASSWORD")  # add password to environment using usethis::edit_r_environ()

wide_files <- list.files("raw/staging_diarrhea_wide", "\\.xlsx$", full.names = TRUE)

# Only the weekly export is retained in this folder now (monthly removed).
wide_results <- lapply(wide_files, process_diarrhea_wide, granularity = "week", password = xlsx_password)
write_metadata_json(wide_results, "raw/staging_diarrhea_wide.json")

standardize_diarrhea_data <- function(data_long) {
  data_long %>%
    mutate(
      # "Total: ..." -> "Total"; numeric ranges standardized below
      age = ifelse(grepl("^Total:", age_raw), "Total", age_raw),
      age = standardize_age_labels(age)
    ) %>%
    select(state_name, age, outcome, time, value, suppressed) %>%
    map_state_to_geography()
}

weekly_long <- standardize_diarrhea_data(wide_results[[1]]$data)

# =============================================================================
# 2. Pivot to wide standard format and compute percentages
# =============================================================================

build_standard_table <- function(data_long, suffix) {
  pivot_epic_measures(data_long, c("geography", "age", "time"), "outcome") %>%
    filter(!is.na(age)) %>%
    rename(
      n_diarrhea = diarrhea,
      n_vomiting = vomiting,
      n_rotavirus = rotavirus,
      !!paste0("n_all_encounters_", suffix) := all_encounters
    ) %>%
    mutate(
      pct_diarrhea = 100 * n_diarrhea / .data[[paste0("n_all_encounters_", suffix)]],
      pct_vomiting = 100 * n_vomiting / .data[[paste0("n_all_encounters_", suffix)]],
      pct_rotavirus = 100 * n_rotavirus / .data[[paste0("n_all_encounters_", suffix)]]
    ) %>%
    rename(!!paste0("suppressed_flag_all_encounters_", suffix) := suppressed_flag_all_encounters) %>%
    rename_with(~ paste0("epic_", .x), .cols = -c(geography, time, age)) %>%
    arrange(geography, age, time) %>%
    select(
      geography, age, time,
      starts_with("epic_n"),
      starts_with("epic_pct"),
      starts_with("epic_suppressed")
    )
}

weekly_standard <- build_standard_table(weekly_long, "weekly")

# ED visits are the only export refreshed routinely, so they never wait on the
# all-encounters or cyclospora exports below (see UPDATE_NON_ED).
weekly_standard_ed <- weekly_standard %>%
  rename(
    epic_n_ed_diarrhea = epic_n_diarrhea,
    epic_n_ed_vomiting = epic_n_vomiting,
    epic_n_ed_rotavirus = epic_n_rotavirus,
    epic_n_ed_encounters_weekly = epic_n_all_encounters_weekly,
    epic_pct_ed_diarrhea = epic_pct_diarrhea,
    epic_pct_ed_vomiting = epic_pct_vomiting,
    epic_pct_ed_rotavirus = epic_pct_rotavirus,
    epic_suppressed_flag_ed_diarrhea = epic_suppressed_flag_diarrhea,
    epic_suppressed_flag_ed_vomiting = epic_suppressed_flag_vomiting,
    epic_suppressed_flag_ed_rotavirus = epic_suppressed_flag_rotavirus,
    epic_suppressed_flag_ed_encounters_weekly = epic_suppressed_flag_all_encounters_weekly
  ) %>%
  select(
    geography, age, time,
    epic_n_ed_diarrhea, epic_n_ed_vomiting, epic_n_ed_rotavirus, epic_n_ed_encounters_weekly,
    epic_pct_ed_diarrhea, epic_pct_ed_vomiting, epic_pct_ed_rotavirus,
    epic_suppressed_flag_ed_diarrhea, epic_suppressed_flag_ed_vomiting,
    epic_suppressed_flag_ed_rotavirus,
    epic_suppressed_flag_ed_encounters_weekly
  ) %>%
  arrange(geography, age, time) %>%
  # Epic's most recent weeks are still filling in at export time; drop the
  # ones that are clearly incomplete so they don't enter the standard output.
  drop_lagged_weeks("epic_n_ed_encounters_weekly")

# The non-ED exports (all-encounters by age, cyclospora tests) are no longer
# updated. Set UPDATE_NON_ED <- TRUE to reprocess them from their raw folders.
# Otherwise standard/data_weekly.csv.gz keeps its existing all-encounters
# columns and only the ED columns are refreshed; weekly_tests.csv.gz is left
# as is.
UPDATE_NON_ED <- FALSE

# =============================================================================
# 2b. Process the state x age x week "all encounters" (non-ED) diarrhea
#     crosstab and merge it with the ED weekly measure into one standard file,
#     standard/data_weekly.csv.gz. The two sources are exported separately and
#     can have different most-recent complete weeks. A full join on
#     (geography, age, time) merges them without truncating either source to
#     the other's max date -- weeks present in only one source get NA for the
#     other source's columns rather than being silently dropped.
# =============================================================================

process_diarrhea_all_encounters_weekly_wide <- function(file, password = NULL) {
  message("Processing diarrhea all-encounters (state x age) weekly file: ", basename(file))

  loaded <- load_slicerdicer_xlsx(file, password)
  all_rows <- loaded$all_rows
  meta <- loaded$meta

  row12 <- as.character(all_rows[12, ])
  row13 <- as.character(all_rows[13, ])

  n_cols <- ncol(all_rows)
  id_cols <- 3L  # Year, Week, State of Residence (note: different column
                 # order than the ED crosstab's State, Year, Week)

  # Three outcome blocks: diarrhea, "None of the above" (dropped -- fully
  # redundant with Total - diarrhea), Total (all-cause, any reason).
  outcome_raw <- row12[(id_cols + 1):n_cols]
  outcome_raw[outcome_raw == ""] <- NA
  outcome_raw <- zoo::na.locf(outcome_raw, na.rm = FALSE)
  outcome_std <- case_when(
    grepl("^Total", outcome_raw) ~ "encounters_total_weekly",
    grepl("^diarrhea", outcome_raw, ignore.case = TRUE) ~ "all_diarrhea",
    TRUE ~ NA_character_
  )

  age_raw <- trimws(row13[(id_cols + 1):n_cols])

  col_meta <- data.frame(
    col_idx = (id_cols + 1):n_cols,
    outcome = outcome_std,
    age_raw = age_raw,
    stringsAsFactors = FALSE
  )

  data_raw <- all_rows[15:nrow(all_rows), , drop = FALSE]
  colnames(data_raw) <- c("year_raw", "week_raw", "state_name", paste0("v", (id_cols + 1):n_cols))
  rownames(data_raw) <- NULL

  data_raw$year_raw[data_raw$year_raw == ""] <- NA
  data_raw$week_raw[data_raw$week_raw == ""] <- NA
  data_raw$state_name[data_raw$state_name == ""] <- NA
  data_raw <- tidyr::fill(data_raw, year_raw, week_raw, state_name, .direction = "down")

  data_long <- data_raw %>%
    tidyr::pivot_longer(
      cols = starts_with("v"),
      names_to = "col_name",
      values_to = "val"
    ) %>%
    mutate(col_idx = as.integer(sub("v", "", col_name))) %>%
    left_join(col_meta, by = "col_idx") %>%
    filter(!is.na(outcome))  # drop "None of the above" block

  data_long <- filter_full_weeks(data_long, "week_raw", "year_raw")

  data_long <- data_long %>%
    mutate(
      value = unsuppress_value(val),
      suppressed = is_suppressed(val),
      age = trimws(age_raw)
    ) %>%
    # "No value" = encounters with undocumented age; no equivalent bucket in
    # the ED crosstab, so dropped rather than merged as a fabricated group.
    filter(age != "No value") %>%
    mutate(age = standardize_age_labels(age)) %>%
    select(state_name, age, outcome, time, value, suppressed)

  return(list(data = data_long, metadata = meta))
}

standardize_all_encounters_geo <- function(data_long) {
  map_state_to_geography(data_long) %>%
    select(geography, age, outcome, time, value, suppressed)
}

build_all_encounters_weekly_table <- function(data_long) {
  pivot_epic_measures(data_long, c("geography", "age", "time"), "outcome") %>%
    filter(!is.na(age)) %>%
    rename(
      n_all_diarrhea = all_diarrhea,
      n_encounters_total_weekly = encounters_total_weekly
    ) %>%
    mutate(pct_all_diarrhea = 100 * n_all_diarrhea / n_encounters_total_weekly) %>%
    rename_with(~ paste0("epic_", .x), .cols = -c(geography, time, age)) %>%
    arrange(geography, age, time) %>%
    select(
      geography, age, time,
      starts_with("epic_n"),
      starts_with("epic_pct"),
      starts_with("epic_suppressed")
    )
}

if (UPDATE_NON_ED) {
  all_encounters_weekly_files <- list.files(
    "raw/staging_diarrhea_all_encounters_weekly_wide", "\\.xlsx$", full.names = TRUE
  )
  all_encounters_weekly_results <- lapply(
    all_encounters_weekly_files, process_diarrhea_all_encounters_weekly_wide, password = xlsx_password
  )
  write_metadata_json(all_encounters_weekly_results, "raw/staging_diarrhea_all_encounters_weekly_wide.json")

  all_encounters_weekly_long <- standardize_all_encounters_geo(
    bind_rows(lapply(all_encounters_weekly_results, `[[`, "data"))
  )
  all_encounters_weekly_standard <- build_all_encounters_weekly_table(all_encounters_weekly_long)

}

if (!UPDATE_NON_ED) {
  # Carry the frozen all-encounters columns forward from the existing file.
  all_encounters_weekly_standard <- vroom::vroom(
    "standard/data_weekly.csv.gz", show_col_types = FALSE,
    col_types = vroom::cols(geography = "c", age = "c", time = "D")
  ) %>%
    select(geography, age, time, contains("all_diarrhea"), contains("encounters_total_weekly")) %>%
    # Keep only rows that actually hold all-encounters data. The existing file
    # also has ED-only rows (all-encounters columns NA); carrying those forward
    # would re-add any week drop_lagged_weeks() just removed, as an all-NA row.
    filter(if_any(-c(geography, age, time), ~ !is.na(.x)))
}

data_weekly <- full_join(
  weekly_standard_ed, all_encounters_weekly_standard,
  by = c("geography", "age", "time")
) %>%
  arrange(geography, age, time)

vroom::vroom_write(data_weekly, "standard/data_weekly.csv.gz", ",")

standardize_measure_geo <- function(data_long) {
  map_state_to_geography(data_long) %>%
    select(geography, measure, time, value, suppressed)
}

# =============================================================================
# 3. Combine weekly cyclospora lab tests with the state-level "all
#    encounters" diarrhea totals into standard/weekly_tests.csv.gz
# =============================================================================
# raw/staging_diarrhea_all_encounters_weekly_wide/ (section 2b above) already
# contains an age == "Total" row per state/week/outcome -- the all-ages
# diarrhea and total-encounters counts -- so those two measures are reused
# from all_encounters_weekly_long below rather than re-parsed from a separate
# by-state-only crosstab (confirmed identical, aside from +/-1 noise between
# export snapshots, against raw/staging_diarrhea_by_state_wide/ before it was
# dropped). raw/staging_cyclospora_weekly_wide/ has no age dimension and no
# equivalent elsewhere, so it's still parsed directly. Both sources report
# the same "Total encounters, any reason" denominator per state per week, so
# they are combined into one file, standard/weekly_tests.csv.gz, keyed by
# (geography, time).
# =============================================================================

process_cyclospora_weekly_wide <- function(file, password = NULL) {
  message("Processing cyclospora weekly file: ", basename(file))

  loaded <- load_slicerdicer_xlsx(file, password)
  all_rows <- loaded$all_rows
  meta <- loaded$meta

  # id cols: Year, Week, Abnormal Lab Components, State of Residence; value
  # cols: cyclospora lab tests, Total
  data_raw <- all_rows[14:nrow(all_rows), , drop = FALSE]
  colnames(data_raw) <- c("year_raw", "week_raw", "abn_lab_raw", "state_name", "v_tested", "v_total")
  rownames(data_raw) <- NULL

  data_raw$year_raw[data_raw$year_raw == ""] <- NA
  data_raw$week_raw[data_raw$week_raw == ""] <- NA
  data_raw$abn_lab_raw[data_raw$abn_lab_raw == ""] <- NA
  data_raw <- tidyr::fill(data_raw, year_raw, week_raw, abn_lab_raw, .direction = "down")

  data_raw <- data_raw %>%
    mutate(abn_lab = if_else(grepl("^Total:", abn_lab_raw), "Total", abn_lab_raw))

  data_raw <- filter_full_weeks(data_raw, "week_raw", "year_raw")

  data_long <- extract_cyclospora_measures(data_raw, "encounters_total_weekly")

  return(list(data = data_long, metadata = meta))
}

build_weekly_tests_table <- function(data_long) {
  # The cyclospora and all-encounters (age == "Total") sources report the
  # same "Total encounters, any reason" value at (geography, time) --
  # values_fn = max reconciles the duplicate key without double-counting
  # since the two sources agree exactly where they overlap.
  pivot_epic_measures(data_long, c("geography", "time"), "measure", value_fn = max) %>%
    rename(
      n_cyclospora_positive = cyclospora_positive,
      n_cyclospora_tested = cyclospora_tested,
      n_all_diarrhea = all_diarrhea,
      n_encounters_total_weekly = encounters_total_weekly
    ) %>%
    mutate(
      pct_cyclospora_positive = 100 * n_cyclospora_positive / n_cyclospora_tested,
      pct_cyclospora_tested = 100 * n_cyclospora_tested / n_encounters_total_weekly,
      pct_all_diarrhea = 100 * n_all_diarrhea / n_encounters_total_weekly
    ) %>%
    rename_with(~ paste0("epic_", .x), .cols = -c(geography, time)) %>%
    arrange(geography, time) %>%
    select(
      geography, time,
      starts_with("epic_n"),
      starts_with("epic_pct"),
      starts_with("epic_suppressed")
    )
}

if (UPDATE_NON_ED) {
  cyclospora_weekly_files <- list.files("raw/staging_cyclospora_weekly_wide", "\\.xlsx$", full.names = TRUE)
  cyclospora_weekly_results <- lapply(cyclospora_weekly_files, process_cyclospora_weekly_wide, password = xlsx_password)
  write_metadata_json(cyclospora_weekly_results, "raw/staging_cyclospora_weekly_wide.json")

  # All-ages diarrhea/total-encounters rows already computed in section 2b --
  # reused here instead of parsing a duplicate by-state-only crosstab.
  all_encounters_total_age_long <- all_encounters_weekly_long %>%
    filter(age == "Total") %>%
    select(geography, measure = outcome, time, value, suppressed)

  weekly_tests_long <- bind_rows(
    all_encounters_total_age_long,
    standardize_measure_geo(bind_rows(lapply(cyclospora_weekly_results, `[[`, "data")))
  )
  weekly_tests_standard <- build_weekly_tests_table(weekly_tests_long)

  vroom::vroom_write(weekly_tests_standard, "standard/weekly_tests.csv.gz", ",")
}

# =============================================================================
# 3b. Rotavirus abnormal lab results (all encounter types), monthly
#     -> standard/rotavirus_tests_monthly.csv.gz
# =============================================================================
# Session 2891846: "Number of Encounters by (Abnormal) Lab Components and
# State of Residence and Diagnosis (Encounter)", population base All
# Encounters, Country of Residence = United States of America.
# Layout (located by content, not fixed rows): a two-level column crosstab
#   label row 1: "(Abnormal) Lab Components" -> rotavirus | Total (outer group,
#                filled only on its first column; carried rightward)
#   label row 2: "Diagnosis (Encounter)" -> Rotaviral enteritis A08.0 | Total
#   header row : Year, Month, State of Residence (any order)
#   data rows  : Year / Month fill down; one row per state
# The four lab x diagnosis cells map to:
#   rotavirus x A08.0 -> rotavirus_lab_and_icd (positive lab AND coded A08.0)
#   rotavirus x Total -> rotavirus_abnormal_lab (positive lab, any diagnosis)
#   Total     x A08.0 -> rotavirus_icd (coded A08.0, any lab)
#   Total     x Total -> encounters_total (denominator)
# An export with only the lab row (no diagnosis split) still parses: the
# diagnosis is then treated as Total.
# Only the lab measure and its denominator are released (ROTA_RELEASED). The
# A08.0 columns are recognized, so the export parses, but dropped: the ICD
# count is suppressed far more often than the lab count (66% vs 45% of
# state-months), and ED A08.0 diagnoses are already in data_weekly.csv.gz.
# =============================================================================

ROTA_LAB_PATTERNS <- c(rotavirus = "^rotavirus", total = "^Total")
ROTA_DX_PATTERNS  <- c(a08 = "A08\\.0", total = "^Total")
ROTA_MEASURES <- c(
  "rotavirus|a08" = "rotavirus_lab_and_icd",
  "rotavirus|total" = "rotavirus_abnormal_lab",
  "total|a08" = "rotavirus_icd",
  "total|total" = "encounters_total"
)
ROTA_RELEASED <- c("rotavirus_abnormal_lab", "encounters_total")

process_rotavirus_lab_wide <- function(file, password = NULL) {
  message("Processing rotavirus lab monthly file: ", basename(file))

  loaded <- load_slicerdicer_xlsx(file, password)
  all_rows <- loaded$all_rows
  meta <- loaded$meta

  # Header row = first row (after the metadata block) whose first cell is a
  # known row dimension; the value-column labels sit on the row(s) above it
  hdr <- which(seq_len(nrow(all_rows)) > 9 & trimws(all_rows[[1]]) %in% names(ED_ID_LABELS))[1]
  if (is.na(hdr)) stop("Could not locate the row-dimension header in ", basename(file), call. = FALSE)

  id_raw <- trimws(as.character(all_rows[hdr, ]))
  id_cols <- which(id_raw != "")
  id_std <- unname(ED_ID_LABELS[id_raw[id_cols]])
  if (any(is.na(id_std)) || anyDuplicated(id_std) > 0) {
    stop(
      "Unrecognized row dimension(s) in ", basename(file), ": ",
      paste(sprintf("'%s'", id_raw[id_cols]), collapse = ", "),
      ". Update ED_ID_LABELS in ingest.R.", call. = FALSE
    )
  }
  if (!"Month" %in% id_raw[id_cols]) {
    stop("Rotavirus lab export ", basename(file), " is not by Month (row dimensions: ",
         paste(id_raw[id_cols], collapse = " / "), "); only monthly exports are ingested.",
         call. = FALSE)
  }
  val_cols <- setdiff(seq_len(ncol(all_rows)), id_cols)
  # Column-label rows: non-blank in the value columns, between metadata and header
  lbl_rows <- Filter(
    function(r) any(trimws(as.character(all_rows[r, val_cols])) != ""),
    10:(hdr - 1)
  )
  if (!length(lbl_rows) %in% 1:2) {
    stop("Expected 1-2 column-label rows above the header in ", basename(file),
         ", found ", length(lbl_rows), call. = FALSE)
  }
  lab_raw <- trimws(as.character(all_rows[lbl_rows[1], val_cols]))
  lab_raw[lab_raw == ""] <- NA
  lab_raw <- zoo::na.locf(lab_raw, na.rm = FALSE)  # outer group spans columns
  lab_std <- match_outcome_labels(lab_raw, ROTA_LAB_PATTERNS)
  dx_std <- if (length(lbl_rows) == 2) {
    match_outcome_labels(trimws(as.character(all_rows[lbl_rows[2], val_cols])), ROTA_DX_PATTERNS)
  } else {
    rep("total", length(val_cols))
  }
  val_std <- unname(ROTA_MEASURES[paste(lab_std, dx_std, sep = "|")])
  if (anyNA(val_std) || anyDuplicated(val_std) > 0) {
    stop("Unexpected lab x diagnosis column combination in ", basename(file),
         ". Update ROTA_MEASURES in ingest.R.", call. = FALSE)
  }
  message("  Row dimensions: ", paste(id_raw[id_cols], collapse = " / "),
          "; measures: ", paste(val_std, collapse = ", "))

  data_raw <- all_rows[(hdr + 1):nrow(all_rows), c(id_cols, val_cols), drop = FALSE]
  colnames(data_raw) <- c(id_std, val_std)
  rownames(data_raw) <- NULL
  data_raw <- data_raw %>%
    mutate(across(c(year_raw, time_raw, state_name), ~ na_if(trimws(iconv(.x, to = "UTF-8", sub = "")), ""))) %>%
    tidyr::fill(year_raw, time_raw, .direction = "down") %>%
    filter(!is.na(state_name))

  n_before <- n_distinct(data_raw$time_raw, data_raw$year_raw)
  # Partial months at the ends of the range carry day ranges ("Nov 1 – Nov 28")
  data_raw <- data_raw %>%
    filter(time_raw %in% month.abb) %>%
    mutate(time = lubridate::ceiling_date(
      as.Date(paste(year_raw, match(time_raw, month.abb), "01", sep = "-")), "month"
    ) - lubridate::days(1))
  n_partial <- n_before - n_distinct(data_raw$time)
  if (n_partial > 0) message("  Dropped ", n_partial, " partial month(s)")

  n_states_raw <- n_distinct(data_raw$state_name)
  data_long <- data_raw %>%
    select(state_name, time, all_of(val_std)) %>%
    tidyr::pivot_longer(all_of(val_std), names_to = "measure", values_to = "val") %>%
    mutate(value = unsuppress_value(val), suppressed = is_suppressed(val)) %>%
    select(state_name, time, measure, value, suppressed) %>%
    map_state_to_geography()
  message("  Kept ", n_distinct(data_long$geography), " of ", n_states_raw,
          " geographies (non-US / catch-all rows dropped)")

  list(data = data_long, metadata = meta)
}

build_rotavirus_lab_table <- function(data_long) {
  wide <- data_long %>%
    mutate(suppressed = as.integer(suppressed)) %>%
    pivot_wider(id_cols = c(geography, time), names_from = measure,
                values_from = c(value, suppressed), names_glue = "{.value}__{measure}")

  if (anyDuplicated(wide[c("geography", "time")]) > 0) stop("Duplicate geography/time rows in rotavirus lab data")
  needed <- paste0("value__", ROTA_RELEASED)
  if (!all(needed %in% names(wide))) {
    stop("Rotavirus export is missing measure(s): ",
         paste(setdiff(needed, names(wide)), collapse = ", "), call. = FALSE)
  }
  if (anyNA(wide[needed])) stop("Unparsed (non-numeric, non-suppressed) rotavirus cells remain")

  unreleased <- setdiff(unique(data_long$measure), ROTA_RELEASED)
  if (length(unreleased) > 0) {
    message("  Dropping unreleased rotavirus column(s): ", paste(unreleased, collapse = ", "))
  }

  # Suppressed numerators are already imputed as 5, so a suppressed percent is
  # 5 / denominator * 100; its flag is set if numerator or denominator was
  # suppressed.
  wide %>%
    transmute(
      geography,
      time = format(time, "%Y-%m-%d"),
      epic_n_rotavirus_abnormal_lab = value__rotavirus_abnormal_lab,
      epic_n_rotavirus_abnormal_lab_suppressed_flag = suppressed__rotavirus_abnormal_lab,
      epic_n_encounters_total = value__encounters_total,
      epic_n_encounters_total_suppressed_flag = suppressed__encounters_total,
      epic_pct_rotavirus_abnormal_lab = 100 * value__rotavirus_abnormal_lab / value__encounters_total,
      epic_pct_rotavirus_abnormal_lab_suppressed_flag =
        pmax(suppressed__rotavirus_abnormal_lab, suppressed__encounters_total)
    ) %>%
    arrange(geography, time)
}

read_single_staging <- function(folder) {
  f <- list.files(folder, "\\.xlsx$", full.names = TRUE)
  if (length(f) != 1L) stop(folder, " must hold exactly one .xlsx export (found ", length(f), ")")
  f
}

rota_monthly_result <- process_rotavirus_lab_wide(
  read_single_staging("raw/staging_rotavirus_tests_monthly"), xlsx_password
)
write_metadata_json(list(rota_monthly_result), "raw/staging_rotavirus_tests_monthly.json")

rota_monthly_standard <- build_rotavirus_lab_table(rota_monthly_result$data)

message(sprintf(
  "Rotavirus monthly: %d rows, %d geographies, %s to %s", nrow(rota_monthly_standard),
  n_distinct(rota_monthly_standard$geography),
  min(rota_monthly_standard$time), max(rota_monthly_standard$time)
))
for (fl in grep("^epic_n_.*_suppressed_flag$", names(rota_monthly_standard), value = TRUE)) {
  message(sprintf("  imputed cells, %s: %d (%.1f%%)", sub("_suppressed_flag$", "", fl),
                  sum(rota_monthly_standard[[fl]]), 100 * mean(rota_monthly_standard[[fl]])))
}

vroom::vroom_write(rota_monthly_standard, "standard/rotavirus_tests_monthly.csv.gz", ",")

# =============================================================================
# 4. Record processed state
# =============================================================================

process <- dcf::dcf_process_record()
process$vintages$data_weekly.csv.gz$ed <- wide_results[[1]]$metadata[["Date of Export"]]
process$vintages$rotavirus_tests_monthly.csv.gz <- rota_monthly_result$metadata[["Date of Export"]]
if (UPDATE_NON_ED) {
  process$vintages$data_weekly.csv.gz$all_encounters <-
    all_encounters_weekly_results[[1]]$metadata[["Date of Export"]]
  process$vintages$weekly_tests.csv.gz <- list(
    all_encounters = all_encounters_weekly_results[[1]]$metadata[["Date of Export"]],
    cyclospora = cyclospora_weekly_results[[1]]$metadata[["Date of Export"]]
  )
}
dcf::dcf_process_record(updated = process)
