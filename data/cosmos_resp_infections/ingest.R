# =============================================================================
# Epic Cosmos Respiratory Infections Data Ingestion
# Source: Epic SlicerDicer exports - Weekly ED visits (COVID, Flu, RSV)
#         and monthly RSV test positivity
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
# Function: Parse wide-format Epic SlicerDicer CSV
# =============================================================================
# New format: all outcomes (RSV, COVID, flu, all-cause) in one file.
# Row 12: outcome labels (fill rightward)
# Row 13: year/season labels (fill rightward)
# Row 14: week date ranges
# Row 15: column headers (State of Residence, Age at Time of Visit)
# Row 16+: data rows (state fills down, age per row)
# =============================================================================

# Row-15 id column headers expected in the wide exports, mapped to standard
# names. The row-dimension order drifts between SlicerDicer sessions (exports
# up to 2026-10-08 were State x Age; those from 2026-10-23 are Age x State), so
# the id columns are named by header label rather than by position. An
# unrecognized header stops the run instead of silently mislabeling columns --
# extend this map if the session gains or renames a row dimension.
ID_LABELS <- c(
  "State of Residence"   = "state_name",
  "Age at Time of Visit" = "age"
)

process_wide_epic_file <- function(file, password = NULL) {
  message("Processing wide file: ", basename(file))

  is_xlsx <- grepl("\\.xlsx$", file, ignore.case = TRUE)

  if (is_xlsx) {
    # --- Decrypt password-protected xlsx, then read via openxlsx2 ---
    if (!is.null(password) && nzchar(password)) {
      decrypted_file <- tempfile(fileext = ".xlsx")
      cmd <- sprintf(
        'python -m msoffcrypto -p "%s" "%s" "%s"',
        password, normalizePath(file, winslash = "/"), decrypted_file
      )
      status <- system(cmd)
      if (status != 0) stop("Failed to decrypt: ", file)
      load_file <- decrypted_file
    } else {
      load_file <- file
    }
    wb <- openxlsx2::wb_load(load_file)
    all_rows <- openxlsx2::wb_to_df(
      wb, sheet = 1, col_names = FALSE,
      skip_empty_rows = FALSE, skip_empty_cols = FALSE
    )
    if (exists("decrypted_file") && file.exists(decrypted_file)) {
      unlink(decrypted_file)
    }
    # Convert all columns to character; replace NA with ""
    all_rows <- as.data.frame(
      lapply(all_rows, function(x) {
        x <- as.character(x)
        x[is.na(x)] <- ""
        x
      }),
      stringsAsFactors = FALSE
    )

    # --- Extract metadata from header rows 1-8 ---
    meta_fields <- c(
      "Session Title", "Session ID", "Data Model", "Population Base",
      "Population Criteria Filters", "Session Date Range", "Measure",
      "Export User", "Date of Export"
    )
    meta <- list(
      file = file,
      md5 = tools::md5sum(file),
      date_processed = as.character(Sys.time())
    )
    names(meta$md5) <- NULL
    for (i in seq_along(meta_fields)) {
      val <- trimws(as.character(all_rows[i, 2]))
      if (is.na(val) || val == "") val <- ""
      meta[[meta_fields[i]]] <- val
    }

    # Extract header rows (rows 12, 13, 14, 15 in the original spreadsheet)
    row12 <- as.character(all_rows[12, ])
    row13 <- as.character(all_rows[13, ])
    row14 <- as.character(all_rows[14, ])
    row15 <- as.character(all_rows[15, ])

    # Extract data rows (row 16 onward)
    data_raw <- all_rows[16:nrow(all_rows), , drop = FALSE]
    rownames(data_raw) <- NULL

  } else {
    # --- Read CSV (legacy path) ---
    raw_lines <- readLines(file, warn = FALSE)
    raw_lines <- gsub("\x96", "-", raw_lines, useBytes = TRUE)

    parse_csv_row <- function(line) {
      row <- read.csv(
        text = line, header = FALSE,
        stringsAsFactors = FALSE, check.names = FALSE
      )
      sapply(row[1, ], function(x) {
        if (is.na(x)) "" else as.character(x)
      }, USE.NAMES = FALSE)
    }

    # --- Extract metadata from header rows 1-8 ---
    meta_fields <- c(
      "Session Title", "Session ID", "Data Model", "Population Base",
      "Population Criteria Filters", "Session Date Range",
      "Export User", "Date of Export"
    )
    meta <- list(
      file = file,
      md5 = tools::md5sum(file),
      date_processed = as.character(Sys.time())
    )
    names(meta$md5) <- NULL
    for (i in seq_along(meta_fields)) {
      parsed <- parse_csv_row(raw_lines[i])
      val <- if (length(parsed) >= 2) trimws(parsed[2]) else ""
      if (is.na(val)) val <- ""
      meta[[meta_fields[i]]] <- val
    }

    row12 <- parse_csv_row(raw_lines[12])
    row13 <- parse_csv_row(raw_lines[13])
    row14 <- parse_csv_row(raw_lines[14])
    row15 <- parse_csv_row(raw_lines[15])

    data_raw <- read.csv(
      file, skip = 15, header = FALSE,
      stringsAsFactors = FALSE, check.names = FALSE,
      fileEncoding = "windows-1252"
    )
  }

  # =========================================================================
  # Common processing for both xlsx and csv
  # =========================================================================

  # Remove first 2 columns (state, age position labels) from headers
  n_cols <- min(length(row12), length(row13), length(row14)) - 2
  outcomes <- row12[-(1:2)][1:n_cols]
  years_raw <- row13[-(1:2)][1:n_cols]
  weeks_raw <- row14[-(1:2)][1:n_cols]

  # --- Fill outcome labels rightward ---
  outcomes <- trimws(outcomes)
  outcomes[outcomes == ""] <- NA
  outcomes <- zoo::na.locf(outcomes, na.rm = FALSE)

  # Map to standard column names
  outcome_std <- case_when(
    grepl("RSV", outcomes, ignore.case = TRUE)   ~ "n_rsv",
    grepl("COVID", outcomes, ignore.case = TRUE)  ~ "n_covid",
    grepl("flu", outcomes, ignore.case = TRUE)    ~ "n_flu",
    grepl("Total", outcomes)                      ~ "n_all_encounters_weekly",
    TRUE ~ NA_character_
  )

  # --- Fill year/season labels rightward ---
  years_raw <- trimws(years_raw)
  years_raw[years_raw == ""] <- NA
  years_raw <- zoo::na.locf(years_raw, na.rm = FALSE)

  # Parse first and last 4-digit year from season string
  # e.g. "2024 – 2025" -> year1=2024, year2=2025; "2025" -> year1=year2=2025
  year1 <- as.integer(stringr::str_extract(years_raw, "^\\d{4}"))
  year2 <- as.integer(stringr::str_extract(years_raw, "\\d{4}$"))
  is_cross_year <- year1 != year2

  # --- Parse start and end dates from week ranges ---
  # Extract the FIRST "Mon DD" pattern for start date
  start_match <- stringr::str_match(
    weeks_raw,
    "^(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\\s+(\\d+)"
  )
  start_month_str <- start_match[, 2]
  start_day <- as.integer(start_match[, 3])
  start_month_num <- match(start_month_str, month.abb)

  # Extract the LAST "Mon DD" pattern for end date: "Dec 29 – Jan 4" -> "Jan" + "4"
  # This avoids needing to handle the en-dash character encoding
  end_match <- stringr::str_match(
    weeks_raw,
    "(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)\\s+(\\d+)\\s*$"
  )
  end_month_str <- end_match[, 2]
  end_day <- as.integer(end_match[, 3])
  end_month_num <- match(end_month_str, month.abb)

  # Determine year: for cross-year seasons, Dec dates -> year1, else -> year2
  start_year <- ifelse(is_cross_year & start_month_num == 12, year1, year2)
  end_year   <- ifelse(is_cross_year & end_month_num == 12, year1, year2)
  start_date <- as.Date(paste(start_year, start_month_num, start_day, sep = "-"))
  end_date   <- as.Date(paste(end_year, end_month_num, end_day, sep = "-"))

  # Number of days in the week range (7 = complete week)
  n_days <- as.integer(end_date - start_date) + 1L

  # Build column metadata
  col_meta <- data.frame(
    col_idx = seq_len(n_cols),
    outcome = outcome_std,
    end_date = end_date,
    n_days = n_days,
    stringsAsFactors = FALSE
  )

  # --- Clean data rows ---
  # Ensure all columns are character (xlsx may have mixed types)
  data_raw <- as.data.frame(
    lapply(data_raw, as.character),
    stringsAsFactors = FALSE
  )

  # --- Resolve the two id columns from the row-15 header labels ---
  id_raw <- trimws(as.character(row15[1:2]))
  id_std <- unname(ID_LABELS[id_raw])
  if (any(is.na(id_std)) || anyDuplicated(id_std) > 0) {
    stop(
      "Unrecognized id column header(s) in row 15 of ", basename(file), ": ",
      paste(sprintf("'%s'", id_raw), collapse = ", "),
      ". Update ID_LABELS in ingest.R.",
      call. = FALSE
    )
  }
  message("  Row dimensions: ", paste(id_raw, collapse = " x "))

  # Clean first two columns and name them from the header labels
  data_raw[[1]] <- trimws(data_raw[[1]])
  data_raw[[2]] <- trimws(data_raw[[2]])
  colnames(data_raw)[1:2] <- id_std

  # Fill both id columns down: the outer dimension is only filled on the first
  # row of each group (blank = same as above); the inner one is never blank
  data_raw$state_name[data_raw$state_name == ""] <- NA
  data_raw$age[data_raw$age == ""] <- NA
  data_raw <- tidyr::fill(data_raw, state_name, age, .direction = "down")

  # --- Name data columns and trim to match metadata ---
  n_data <- min(ncol(data_raw) - 2, n_cols)
  dc <- paste0("d", seq_len(n_data))
  colnames(data_raw)[3:(n_data + 2)] <- dc
  data_raw <- data_raw[, c("state_name", "age", dc)]

  # --- Pivot to long format ---
  data_long <- data_raw %>%
    tidyr::pivot_longer(
      cols = all_of(dc),
      names_to = "col_name",
      values_to = "val"
    ) %>%
    mutate(col_idx = as.integer(sub("d", "", col_name))) %>%
    left_join(col_meta, by = "col_idx") %>%
    filter(!is.na(outcome), !is.na(end_date), n_days >= 7) %>%
    mutate(
      val = trimws(val),
      suppressed = val == "10 or fewer",
      value = suppressWarnings(as.numeric(ifelse(suppressed, "5", val)))
    ) %>%
    select(state_name, age, outcome, time = end_date, value, suppressed)

  return(list(data = data_long, metadata = meta))
}


# =============================================================================
# 1. Process wide-format files from raw/staging_resp_infections_wide/
# =============================================================================

# Password for xlsx files from environment variable
xlsx_password <- Sys.getenv("EPIC_XLSX_PASSWORD")  # add password to enviornment using usethis::edit_r_environ()

wide_files <- list.files(
  "raw/staging_resp_infections_wide", "\\.(csv|xlsx)$", full.names = TRUE
)
wide_results <- lapply(wide_files, process_wide_epic_file, password = xlsx_password)
wide_combined <- bind_rows(lapply(wide_results, `[[`, "data"))

# Save metadata from wide-format file headers to JSON
wide_metadata <- lapply(wide_results, `[[`, "metadata")
jsonlite::write_json(
  wide_metadata,
  "raw/staging_resp_infections_wide.json",
  auto_unbox = TRUE,
  pretty = TRUE
)

# --- Filter to US states + DC + national total ---
valid_states <- c(state.name, "District of Columbia")

wide_combined <- wide_combined %>%
  mutate(
    # National total rows: state starts with "Total:" (no "bucket" = not per-state subtotal)
    is_national = grepl("^Total", state_name),
    # Per-state age subtotal: age starts with "Total:"
    is_age_total = grepl("^Total:", age),
    # Clean state name
    state_clean = case_when(
      is_national ~ "Total",
      state_name %in% valid_states ~ state_name,
      TRUE ~ NA_character_
    ),
    # Clean age: "Total:..." -> "Total"
    age_clean = ifelse(is_age_total, "Total", age)
  ) %>%
  filter(!is.na(state_clean)) %>%
  select(state_name = state_clean, age = age_clean, outcome, time, value, suppressed)

# --- Standardize age groups ---
# Raw ages: "Less than 1 Years", "? 1 and < 5 Years" (≥ as ?), "65 Years or more"
# The raw data uses exclusive upper bounds (< 5, < 18, etc.) so we subtract 1
# to get inclusive ranges: 1-4, 5-17, 18-49, 50-64
wide_combined <- wide_combined %>%
  mutate(
    age = trimws(age),
    # "Less than 1 Years" -> "<1 Years"
    age = stringr::str_replace(age, "^Less than\\s+(\\d+).*$", "<\\1 Years"),
    # "65 Years or more" -> "65+ Years"
    age = stringr::str_replace(age, "^(\\d+)\\s+Years or more$", "\\1+ Years"),
    # "? X and < Y Years" -> "X-(Y-1) Years" (subtract 1 from exclusive upper bound)
    age = {
      m <- stringr::str_match(age, "^[^0-9]*?(\\d+)\\s+and\\s+<\\s*(\\d+)\\s*Years?$")
      lower <- m[, 2]
      upper <- as.character(as.integer(m[, 3]) - 1L)
      ifelse(!is.na(lower), paste0(lower, "-", upper, " Years"), age)
    }
  )

# --- Map state names to FIPS geography codes ---
wide_combined <- wide_combined %>%
  mutate(
    geography_name = ifelse(state_name == "Total", "United States", state_name)
  ) %>%
  left_join(state_fips_lookup, by = "geography_name") %>%
  filter(!is.na(geography)) %>%
  select(-state_name, -geography_name)

# --- Pivot wider: one row per (geography, age, time) ---
value_wide <- wide_combined %>%
  select(geography, age, time, outcome, value) %>%
  pivot_wider(names_from = outcome, values_from = value, values_fn = sum)

suppressed_wide <- wide_combined %>%
  mutate(
    supp_col = sub("^n_", "suppressed_flag_", outcome),
    suppressed = as.integer(suppressed)
  ) %>%
  select(geography, age, time, supp_col, suppressed) %>%
  pivot_wider(names_from = supp_col, values_from = suppressed, values_fn = max)

merged_weekly <- value_wide %>%
  left_join(suppressed_wide, by = c("geography", "age", "time"))


# =============================================================================
# 2. Compute percentages and apply filters
# =============================================================================

merged_weekly <- merged_weekly %>%
  filter(!is.na(age)) %>%
  mutate(
    pct_rsv   = 100 * n_rsv / n_all_encounters_weekly,
    pct_flu   = 100 * n_flu / n_all_encounters_weekly,
    pct_covid = 100 * n_covid / n_all_encounters_weekly
  ) %>%
  # Add epic_ prefix to all columns except geography, time, age
  rename_with(
    ~ paste0("epic_", .x),
    .cols = -c(geography, time, age)
  ) %>%
  arrange(geography, age, time) %>%
  mutate(time = as.Date(time)) %>%
  # --- Flag and remove recent weeks with a likely reporting lag ---
  # Among the 4 most recent weeks per geography/age group, drop any week
  # where total encounter volume fell more than 50% vs. a stable baseline
  # (the median of the 4 weeks before that window) -- a sign of
  # incomplete/still-arriving Epic Cosmos data, not a real decline.
  # Using a fixed baseline (rather than the immediately prior week) ensures
  # weeks that stay low after an initial drop keep getting flagged, instead
  # of only the first week of the decline.
  group_by(geography, age) %>%
  mutate(
    week_rank = dplyr::min_rank(dplyr::desc(time)),
    baseline = median(epic_n_all_encounters_weekly[week_rank %in% 5:8], na.rm = TRUE),
    remove = if_else(
      week_rank <= 4 &
        !is.na(baseline) &
        epic_n_all_encounters_weekly < 0.5 * baseline,
      1, 0
    )
  ) %>%
  filter(remove != 1) %>%
  dplyr::select(-remove, -week_rank, -baseline) %>%
  ungroup() %>%
  dplyr::select(
    geography, age, time,
    starts_with("epic_n"),
    starts_with("epic_pct"),
    starts_with("epic_suppressed")
  )%>%
  mutate(dow = weekdays(time),
         time = if_else(dow=='Sunday', time+6, time)) %>% #week end date in the case of Sunday
  filter(dow %in% c('Sunday', 'Saturday')) %>% #removes partial weeks
  dplyr::select(-dow)

vroom::vroom_write(
  merged_weekly,
  "standard/weekly.csv.gz",
  ","
)


# =============================================================================
# 3. Process old-format staging data (long format, separate files per outcome)
# =============================================================================

raw1 <- dcf::dcf_process_epic_staging(cleanup=F, staging_dir = "raw/staging_resp_infections",)

process <- dcf::dcf_process_record()
meta_files <- list.files("raw", "json", full.names = TRUE)
raw_vintages <- lapply(
  structure(
    meta_files,
    names = gsub(".*/|\\..*", "", meta_files)
  ),
  function(meta_file) {
    meta <- jsonlite::read_json(meta_file)[[1L]]
    as.character(as.Date(meta[["Date of Export"]], "%m/%d/%Y"))
  }
)

# Load and standardize all raw .csv.xz files
files <- list.files("raw", "\\.csv\\.xz", full.names = TRUE)

data <- lapply(files, function(file) {

  d <- vroom::vroom(file, show_col_types = FALSE, guess_max = Inf)

  # Drop partial trailing/leading months (e.g. "Dec 1 – Dec 4") -- not
  # comparable to whole months and unrecognized by dcf::dcf_standardize_epic()
  if ("month" %in% names(d)) {
    partial_months <- setdiff(unique(d$month), month.abb)
    if (length(partial_months) > 0) {
      message(
        basename(file), ": dropping ", sum(d$month %in% partial_months),
        " row(s) with partial month period(s): ",
        paste(partial_months, collapse = ", ")
      )
      d <- d[d$month %in% month.abb, ]
    }
  }

  d2 <- dcf::dcf_standardize_epic(d)

  if('month' %in% names(d)){
    d2$time = paste0(d2$time, '-01')
  }

  if('Year' %in% names(d2) & !('time' %in% names(d2)) ){
    first_date <- mdy(strsplit(d2$Year, " - ")[[1]][1])
    d2$time = paste0(lubridate::year(first_date), '-01-01')
  }

  if ("geography" %in% names(d2)) {
    d2 <- d2 %>%
      mutate(geography = if_else(geography=='0','00', geography)
      )
  }

  if ("time" %in% names(d2)) {

    d2 <- d2 %>%
      mutate(time = as.Date(time),
             weekday = weekdays(time),
             time = if_else(weekday=='Sunday', time+6, time), #week end date
             time = as.character(time)
      ) %>%
      dplyr::select(-weekday)
  }

  if ("age" %in% names(d2)) {
    d2 <- d2 %>%
      mutate(age = stringr::str_replace(age, "^Less than\\s+(\\d+)", "<\\1 Years"),
             age = stringr::str_replace(age, "^(\\d+) or more$", "≥\\1 Years"),
             age = stringr::str_replace(age, "^≥\\s*(\\d+) and <\\s*(\\d+)$", "\\1-\\2 Years"),
             age = if_else(
               age=="1-5 Years", "1-4 Years",
               if_else( age=="5-18 Years", "5-17 Years",
                        if_else(age=="18-25 Years", "18-24 Years",
                                if_else(age=="18-50 Years", "18-49 Years",
                                        if_else( age=="25-35 Years" , "25-34 Years",
                                                 if_else( age=="35-45 Years", "35-44 Years",
                                                          if_else( age=="45-55 Years", "45-54 Years",
                                                                   if_else( age=="50-65 Years", "50-64 Years",
                                                                            if_else( age=="55-65 Years", "55-64 Years",
                                                                                     if_else( age=="≥65 Years", "65+ Years",
                                                                                              age
                                                                                     ))))))))))

      )
  }

  return(d2)
})
names(data) <- sub("\\..*", "", basename(files))

# -----------------------------------------------------------------------------
# 4. RSV test data (monthly) -- wide crosstab from raw/staging_rsv_tests_wide/
# -----------------------------------------------------------------------------
# Session 2887144: Admissions data model, Population Base "All Admissions",
# filter Diagnosis (All): J12-J18 (pneumonia). Layout:
#   Row 11: measure labels (fill rightward)
#   Row 12: year (fill rightward)
#   Row 13: month abbreviation
#   Row 14: row-dimension headers (Age at Admission, State of Residence)
#   Row 15+: data (age fills down; state per row; "Total: ..." state rows are
#            national totals for that age bucket)
# Replaces the earlier long-format CSVs (raw/rsv_tests.csv.xz), which merged
# five sessions with different population bases into one table.
# Layout is resolved from the header rows; anything unrecognized stops the run.

TEST_DIM_LABELS <- c(
  "Age at Admission"   = "age",
  "State of Residence" = "state_name"
)
TEST_MEASURE_PATTERNS <- c(
  epic_n_ed_j12_j18           = "^Number of Admissions",
  epic_pct_j12_j18_tested_rsv = "^Percentage with \\(All\\) Lab Components: RSV tests",
  epic_pct_rsv_pos_tests      = "^Percentage with \\(Abnormal\\) Lab Components: RSV positive tests"
)
# Raw age bucket -> standard label (regex, matched in order)
TEST_AGE_PATTERNS <- c(
  "^Less than 5 years$"              = "<5 Years",
  "^\\D*5 and < 18 years$"           = "5-17 Years",
  "^\\D*18 and < 40 years$"          = "18-39 Years",
  "^\\D*40 and < 65 years$"          = "40-64 Years",
  "^65 years or more$"               = "65+ Years",
  "^Total"                           = "Total"
)

read_rsv_test_crosstab <- function(file, password = NULL) {
  message("Processing RSV test crosstab: ", basename(file))
  load_file <- file
  if (!is.null(password) && nzchar(password)) {
    load_file <- tempfile(fileext = ".xlsx")
    status <- system(sprintf(
      'python -m msoffcrypto -p "%s" "%s" "%s"',
      password, normalizePath(file, winslash = "/"), load_file
    ))
    if (status != 0) stop("Failed to decrypt: ", file)
    on.exit(unlink(load_file), add = TRUE)
  }
  g <- openxlsx2::wb_to_df(
    openxlsx2::wb_load(load_file), sheet = 1, col_names = FALSE,
    skip_empty_rows = FALSE, skip_empty_cols = FALSE
  )
  g <- as.data.frame(lapply(g, function(x) {
    x <- iconv(as.character(x), to = "UTF-8", sub = "")
    x[is.na(x)] <- ""
    trimws(x)
  }), stringsAsFactors = FALSE)

  # Locate the row-dimension header row by content
  hdr <- which(g[[1]] %in% names(TEST_DIM_LABELS))[1]
  if (is.na(hdr)) stop("Could not find row-dimension header row in ", basename(file))

  # Session metadata: scan every non-blank key/value row above the header block
  # (the block length varies between sessions, e.g. an extra "Measure" row) and
  # normalize keys like "Population Criteria Filters: These criteria are..."
  meta <- list(file = file, md5 = unname(tools::md5sum(file)),
               date_processed = as.character(Sys.time()))
  for (i in seq_len(hdr - 1)) {
    key <- sub(":.*$", "", g[i, 1])
    if (key != "" && g[i, 2] != "" && is.null(meta[[key]])) meta[[key]] <- g[i, 2]
  }
  if (is.null(meta[["Date of Export"]]) ||
      is.na(as.Date(meta[["Date of Export"]], "%m/%d/%Y"))) {
    stop("No parseable 'Date of Export' in the metadata block of ", basename(file),
         call. = FALSE)
  }
  dim_raw <- unlist(g[hdr, 1:2], use.names = FALSE)
  dims <- unname(TEST_DIM_LABELS[dim_raw])
  if (any(is.na(dims)) || anyDuplicated(dims)) {
    stop("Unrecognized row dimensions in ", basename(file), ": ",
         paste(sprintf("'%s'", dim_raw), collapse = ", "),
         ". Update TEST_DIM_LABELS in ingest.R.", call. = FALSE)
  }

  vc <- 3:ncol(g)
  fill_right <- function(x) { x[x == ""] <- NA; zoo::na.locf(x, na.rm = FALSE) }
  meas_raw <- fill_right(unlist(g[hdr - 3, vc]))
  yr       <- fill_right(unlist(g[hdr - 2, vc]))
  mo       <- unlist(g[hdr - 1, vc])

  meas_std <- vapply(meas_raw, function(l) {
    hit <- names(TEST_MEASURE_PATTERNS)[vapply(TEST_MEASURE_PATTERNS, grepl, logical(1), x = l)]
    if (length(hit) != 1) {
      stop("Unrecognized or ambiguous measure label '", l, "' in ", basename(file),
           ". Update TEST_MEASURE_PATTERNS in ingest.R.", call. = FALSE)
    }
    hit
  }, character(1), USE.NAMES = FALSE)
  if (!all(mo %in% month.abb)) {
    stop("Unexpected month header(s): ", paste(setdiff(mo, month.abb), collapse = ", "))
  }

  col_meta <- data.frame(
    col = paste0("v", seq_along(vc)), measure = meas_std,
    time = format(lubridate::ceiling_date(
      as.Date(paste(yr, mo, "01"), format = "%Y %b %d"), "month") - 1, "%Y-%m-%d"),
    stringsAsFactors = FALSE
  )

  body <- g[(hdr + 1):nrow(g), , drop = FALSE]
  names(body) <- c(dims, col_meta$col)
  body$age[body$age == ""] <- NA
  body <- tidyr::fill(body, age, .direction = "down")
  body <- body[body$state_name != "", , drop = FALSE]

  long <- body %>%
    pivot_longer(all_of(col_meta$col), names_to = "col", values_to = "val") %>%
    left_join(col_meta, by = "col") %>%
    select(-col) %>%
    pivot_wider(names_from = measure, values_from = val)

  list(data = long, metadata = meta)
}

test_files <- list.files("raw/staging_rsv_tests_wide", "\\.xlsx$", full.names = TRUE)
if (length(test_files) == 0) stop("No RSV test exports found in raw/staging_rsv_tests_wide/")
test_results <- lapply(test_files, read_rsv_test_crosstab, password = xlsx_password)
jsonlite::write_json(lapply(test_results, `[[`, "metadata"),
                     "raw/staging_rsv_tests_wide.json", auto_unbox = TRUE, pretty = TRUE)
tests_raw <- bind_rows(lapply(test_results, `[[`, "data"))

# --- Geography: US states + DC; "Total: ..." rows are national ---------------
dropped_geo <- setdiff(unique(tests_raw$state_name[!grepl("^Total", tests_raw$state_name)]),
                       c(state.name, "District of Columbia"))
if (length(dropped_geo)) message("RSV tests: dropping non-US rows: ", paste(dropped_geo, collapse = ", "))

# --- Age labels ---------------------------------------------------------------
std_age <- function(a) {
  out <- rep(NA_character_, length(a))
  for (p in names(TEST_AGE_PATTERNS)) out[is.na(out) & grepl(p, a)] <- TEST_AGE_PATTERNS[[p]]
  if (any(is.na(out))) {
    stop("Unrecognized age bucket(s): ", paste(unique(a[is.na(out)]), collapse = "; "),
         ". Update TEST_AGE_PATTERNS in ingest.R.", call. = FALSE)
  }
  out
}

pct_num <- function(x) suppressWarnings(as.numeric(na_if(gsub("[%,]", "", x), "-")))

monthly_tests <- tests_raw %>%
  mutate(geography_name = case_when(
    grepl("^Total", state_name) ~ "United States",
    state_name %in% c(state.name, "District of Columbia") ~ state_name,
    TRUE ~ NA_character_
  )) %>%
  filter(!is.na(geography_name)) %>%
  left_join(state_fips_lookup, by = "geography_name") %>%
  mutate(
    age = std_age(age),
    # Rule 1: count -- "10 or fewer"/blank -> 5, flagged
    epic_n_ed_j12_j18_suppressed_flag = if_else(
      epic_n_ed_j12_j18 %in% c("", "10 or fewer"), 1L, 0L),
    epic_n_ed_j12_j18 = if_else(
      epic_n_ed_j12_j18_suppressed_flag == 1L, 5,
      suppressWarnings(as.numeric(gsub(",", "", epic_n_ed_j12_j18)))),
    epic_pct_j12_j18_tested_rsv = pct_num(epic_pct_j12_j18_tested_rsv),
    epic_pct_rsv_pos_tests      = pct_num(epic_pct_rsv_pos_tests),
    # Flags computed before imputation
    epic_pct_j12_j18_tested_rsv_suppressed_flag = as.integer(is.na(epic_pct_j12_j18_tested_rsv)),
    epic_pct_rsv_pos_tests_suppressed_flag      = as.integer(is.na(epic_pct_rsv_pos_tests)),
    # Percents: suppressed cells are deliberately left NA (flag 1), not imputed.
    # Both percents share the same denominator -- all J12-J18 admissions in the
    # cell (SlicerDicer "Percentage with ... Lab Components" is a share of the
    # population, not of those tested: observed % positive never exceeds
    # % tested, and implied positive counts are all > 10).
    # Legacy single flag kept for backward compatibility (= count flag)
    suppressed_rsv_test = epic_n_ed_j12_j18_suppressed_flag
  ) %>%
  select(
    geography, time, age,
    epic_n_ed_j12_j18, epic_n_ed_j12_j18_suppressed_flag,
    epic_pct_j12_j18_tested_rsv, epic_pct_j12_j18_tested_rsv_suppressed_flag,
    epic_pct_rsv_pos_tests, epic_pct_rsv_pos_tests_suppressed_flag,
    suppressed_rsv_test
  ) %>%
  arrange(geography, age, time)

# --- Validation ---------------------------------------------------------------
if (any(is.na(monthly_tests$geography))) stop("RSV tests: unmatched geography")
if (anyDuplicated(monthly_tests[, c("geography", "time", "age")])) {
  stop("RSV tests: duplicate geography/time/age rows -- overlapping staging exports?")
}
if (any(is.na(monthly_tests$epic_n_ed_j12_j18))) stop("RSV tests: NA count after imputation")
for (m in c("epic_pct_j12_j18_tested_rsv", "epic_pct_rsv_pos_tests")) {
  v <- monthly_tests[[m]]
  f <- monthly_tests[[paste0(m, "_suppressed_flag")]]
  if (any(is.na(v) & f == 0L)) stop(m, ": NA value with flag 0")
  if (any(!is.na(v) & f == 1L)) stop(m, ": suppressed percent should be left NA")
  if (any(v < 0 | v > 100, na.rm = TRUE)) stop(m, ": value outside [0, 100]")
}
# Positives are a subset of those tested (same admissions denominator)
if (any(monthly_tests$epic_pct_rsv_pos_tests >
        monthly_tests$epic_pct_j12_j18_tested_rsv + 1e-9, na.rm = TRUE)) {
  stop("RSV tests: % positive exceeds % tested -- check the measure denominators")
}
for (m in c("epic_n_ed_j12_j18", "epic_pct_j12_j18_tested_rsv", "epic_pct_rsv_pos_tests")) {
  f <- monthly_tests[[paste0(m, "_suppressed_flag")]]
  message("RSV tests ", m, ": ", sum(f), " suppressed (",
          sum(f == 1L & !is.na(monthly_tests[[m]])), " imputed, ",
          sum(f == 1L & is.na(monthly_tests[[m]])), " left NA)")
}

vroom::vroom_write(
  monthly_tests,
  "standard/monthly_tests.csv.gz",
  ","
)

vroom::vroom_write(data$rsv_tests, "standard/no_geo.csv.gz", ",")

# -----------------------------------------------------------------------------
# 5. Record processed state
# -----------------------------------------------------------------------------
process$vintages <- list(
  weekly.csv.gz = max(unlist(raw_vintages[c(
    "all_encounters",
    "covid",
    "flu",
    "rsv"
  )])),
  no_geo.csv.gz = raw_vintages$rsv_tests,
  monthly_tests.csv.gz = max(vapply(test_results, function(r) {
    as.character(as.Date(r$metadata[["Date of Export"]], "%m/%d/%Y"))
  }, character(1)))
)
dcf::dcf_process_record(updated = process)
