# CalibDBReader changelog

All notable changes to CalibDBReader are documented in this file.

## Unreleased

## [1.2.2-dev.10] - 2026-12-11

- Extend the temporary open-ended calibration cutoff by ten calendar years for simulated acquisitions, including leap-day handling.
- Remove the stale tracked build copy that still imported Pandas.

## [1.2.2-dev.9] - 2026-11-22

- Discover channel-specific JSON manifests and keep support for legacy manifest.json and version.yml.
- Report ambiguous manifests and mismatched declared channels.

## [1.2.2-dev.8] - 2026-11-21

- Document how to retrieve the HRIC channel-wide distortion table by acquisition date without a filter selector.
- Describe the resolved file path and the Polars DataFrame returned by CSV lookups with `read_data=True`.

## [1.2.2-dev.7] - 2026-11-12

- Read STC calibration catalogs with named filters, legacy metadata and timing and temperature selectors.

- Add the `dbdisplay` command to show a calibration catalog CSV as a terminal
  table. Use `--check` to show whether each referenced file exists.

## [1.2.2-dev.6] - 2026-11-11

- Normalize acquisition dates to UTC, treat catalog end dates as inclusive, and refresh rows declared as Now.
- Reject ambiguous lookups and paths outside the calibration database. Validate DAT labels and payloads.
- Expose catalog metadata and source LIDVIDs, and require semantic-version-tools 1.5 or later.

## [1.2.2-dev.5] - 2026-11-09

- Select calibration records by exact `Instrument_Mode` when requested and report missing or ambiguous matches.
- Read solar irradiance CSV tables with leading comment lines and preserve the calibration product LIDVID.


## [1.2.2-dev.4] - 2026-10-20

### Changed

- Advance the package version from `1.2.2-dev.3` to `1.2.2-dev.4` and synchronize workspace
  dependency versions in the lockfile.
- Update release documentation and add dedicated release notes.
- No runtime or calibration algorithm changes are introduced by this release.

## [1.2.2-dev.3] - 2026-10-15

### Changed

- Refresh dependency locks and synchronize development environments on Python 3.14.
- Advance the software version to `1.2.2-dev.3`; generated PDS4 product VID remains `0.1`.


### Changed

- Advance the development version to `1.2.2-dev.1`.
- Advance the development version to `1.2.2-dev.2`.
- Add source markers for audit findings concerning empty query results,
  database-root path containment, and missing PDS labels.

### Documentation

- Adopt the Calibrator-wide `TODO SIMCAL-NNN` open-issue marker convention.
- Clarify compatibility with the Calibrator-wide kernel-folder and
  `MetakernelInfo` integration: database roots, indexes, and reader APIs are
  unchanged.
- Reference the detailed cross-repository issue register in `SimCal/TODO.md`.

### Verification

- All 27 local tests pass on Python 3.14.8 after dependency synchronization.
- Offline lockfile checks and installed dependency consistency checks pass.

## Version 1.2.1 - 2026-07-20

### Changed

- Accept database names as strings or `Path` objects, with or without the
  `.csv` suffix.
- Exclude historical build artifacts from Ruff source checks.

### Fixed

- Prevent a configured filename such as `sim_stc_cal_db_v1.0.csv` from being
  expanded to `sim_stc_cal_db_v1.0.csv.csv`.
- Read the LVID from namespaced PDS4 labels associated with CSV calibration
  products.

## Version 1.1.0

- Migrated database and CSV dataframes from Pandas to Polars.

## Version 1.0.3

- Fixed array-shape handling.

## Version 1.0.2

- Fixed database reader defects.

## Version 1.0.0

- Added the optional `CalibrationProduct` class.
- Added the `lvid` field.

## Version 0.4.0

- Migrated project packaging to Poetry.

## Version 0.3.0

- Added the optional `check_git` switch.

## Version 0.2.0

- Added NumPy compressed-file (`.npz`) support.
- Added the `Arrays` field for named arrays in NumPy archives.

## Version 0.1.1

- Converted the `File` field from `str` to `Path`.

## Version 0.1.0

- First release.
