#!/usr/bin/env python3
"""NDA release QC: identity, visit and interview_date / interview_age consistency across structures.

Run this on the staging directory before vtcmd. It treats the structures we generate
(ndar_subject01, asr01, ...) as the reference, and checks the structures delivered by
collaborators (default: mncanda01, device01) against them.

Rule: for one person, interview_date minus interview_age (in whole months) gives an implied
birth month. Our visit structures pin that to B or B+1, where B is the earliest one. Any
external row outside B..B+1 is two or more months off and will (eventually) be flagged by
NDA as "MISCALCULATED AGE - INTERVIEW DATE INCONSISTENT WITH AGE".

Checks (any failure -> exit 1):
  missing_required subjectkey / src_subject_id / interview_date / interview_age / sex blank
  id_mapping       a GUID with >1 src_subject_id, or a src_subject_id with >1 GUID
  sex_mismatch     a GUID with more than one sex value across structures
  duplicate_visit  same GUID + interview_date twice in one reference structure
  visit_not_in_subject  reference row whose (GUID, date, age) has no ndar_subject01 row
                   (both visit checks skip --skip-visit-checks, default image03)
  unparseable      interview_date not MM/DD/YYYY, or interview_age not numeric
  future_date      interview_date later than --as-of (default: today)
  reference_spread a GUID whose reference structures disagree with each other
  unknown_guid     external GUID with no reference record (can't be checked)
  age_mismatch     external row whose age is outside the consistent window

Outputs (in --out):
  qc_summary.csv                       one row per failing check
  <structure>_age_mismatch.csv         collaborator-ready list with the acceptable ages
  <check>_rows.csv                     rows behind the other failing checks

Optional --fix-out DIR writes corrected copies of the external structures to DIR, moving
each mismatched age to the nearest acceptable value. Staging is never modified.

Usage:
  ndar_qc.py STAGING_DIR [--external mncanda01,device01] [--skip-visit-checks image03]
             [--out DIR] [--as-of YYYY-MM-DD] [--fix-out DIR]
Exit codes: 0 pass, 1 QC failures, 2 bad input.
"""
import argparse
import datetime
import glob
import os
import sys

import numpy as np
import pandas as pd

KEYS = ["subjectkey", "src_subject_id", "interview_date", "interview_age"]
OPTIONAL = ["sex"]


def read_nda(path, usecols=None):
    """Return (line1, DataFrame of strings). NDA csv: line 1 'structure,version', line 2 header."""
    with open(path) as fh:
        line1 = fh.readline().rstrip("\r\n")
    df = pd.read_csv(path, skiprows=1, dtype=str, keep_default_na=False, usecols=usecols)
    return line1, df


def add_month_fields(df):
    df = df.copy()
    df["_date"] = pd.to_datetime(df["interview_date"], format="%m/%d/%Y", errors="coerce")
    df["_age"] = pd.to_numeric(df["interview_age"], errors="coerce")
    df["_month_idx"] = df["_date"].dt.year * 12 + df["_date"].dt.month
    df["_dob_m"] = df["_month_idx"] - df["_age"]
    return df


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("staging")
    ap.add_argument("--external", default="mncanda01,device01",
                    help="comma-separated structures delivered by collaborators")
    ap.add_argument("--skip-visit-checks", default="image03",
                    help="reference structures with many rows per visit; excluded from "
                         "duplicate_visit and visit_not_in_subject")
    ap.add_argument("--out", default=None, help="report dir (default: STAGING/../ndar_qc_<date>)")
    ap.add_argument("--as-of", default=datetime.date.today().isoformat())
    ap.add_argument("--fix-out", default=None, help="write corrected external structures here")
    a = ap.parse_args()

    as_of = pd.Timestamp(a.as_of)
    external = [s.strip() for s in a.external.split(",") if s.strip()]
    out = a.out or os.path.join(os.path.dirname(os.path.abspath(a.staging.rstrip("/"))),
                                f"ndar_qc_{as_of.date().isoformat()}")
    os.makedirs(out, exist_ok=True)

    paths = {os.path.basename(p)[:-4]: p for p in sorted(glob.glob(os.path.join(a.staging, "*.csv")))}
    if not paths:
        print(f"ERROR: no csv files in {a.staging}", file=sys.stderr)
        sys.exit(2)
    missing_ext = [s for s in external if s not in paths]
    if missing_ext:
        print(f"note: external structures not present, skipped: {', '.join(missing_ext)}")
    external = [s for s in external if s in paths]
    reference = [s for s in paths if s not in external]

    frames = []
    for struct, path in paths.items():
        header = pd.read_csv(path, skiprows=1, nrows=0).columns
        absent = [k for k in KEYS if k not in header]
        if absent:
            print(f"ERROR {struct}: missing columns {absent}", file=sys.stderr)
            sys.exit(2)
        _, df = read_nda(path, usecols=KEYS + [c for c in OPTIONAL if c in header])
        df["structure"] = struct
        df["_row"] = np.arange(len(df))  # position in the file, for --fix-out
        frames.append(df)
    d = add_month_fields(pd.concat(frames, ignore_index=True))

    failures = []  # (check, structure, rows, guids, detail)

    def fail(check, rows, detail, fname):
        for struct, g in rows.groupby("structure"):
            failures.append((check, struct, len(g), g["subjectkey"].nunique(), detail))
        rows[[c for c in KEYS + OPTIONAL + ["structure"] if c in rows.columns]].to_csv(os.path.join(out, fname), index=False)

    entries = os.listdir(a.staging)
    leftovers = [f for f in entries if f.endswith((".tmp", ".bak", "~")) or f.startswith(".~")]
    if leftovers:
        print(f"note: leftover temp/backup files in staging: {leftovers}")
    n_other = sum(1 for f in entries if not f.endswith(".csv")) - len(leftovers)
    if n_other:
        print(f"note: {n_other} non-csv entries in staging (image03 associated files etc.); "
              f"vtcmd *.csv will not upload them")

    sex_structs = [st for st, p in paths.items() if "sex" in pd.read_csv(p, skiprows=1, nrows=0).columns]
    is_blank = lambda col: d[col].fillna("").str.strip() == ""
    blank_mask = is_blank("subjectkey") | is_blank("src_subject_id") | is_blank("interview_date") \
        | is_blank("interview_age")
    if "sex" in d.columns:
        blank_mask |= d["structure"].isin(sex_structs) & is_blank("sex")
    blank = d[blank_mask]
    if len(blank):
        fail("missing_required", blank, "required field blank", "missing_required_rows.csv")

    pairs = d.loc[~is_blank("subjectkey") & ~is_blank("src_subject_id"),
                  ["subjectkey", "src_subject_id"]].drop_duplicates()
    multi_g = pairs[pairs.duplicated("subjectkey", keep=False)]["subjectkey"]
    multi_s = pairs[pairs.duplicated("src_subject_id", keep=False)]["src_subject_id"]
    idbad = d[d["subjectkey"].isin(multi_g) | d["src_subject_id"].isin(multi_s)]
    if len(idbad):
        fail("id_mapping", idbad, "GUID <-> src_subject_id not 1:1", "id_mapping_rows.csv")

    if "sex" in d.columns:
        sx = d[d["sex"].fillna("").str.strip() != ""]
        nsex = sx.groupby("subjectkey")["sex"].nunique()
        sexbad = sx[sx["subjectkey"].isin(nsex[nsex > 1].index)]
        if len(sexbad):
            fail("sex_mismatch", sexbad, "GUID has more than one sex value", "sex_mismatch_rows.csv")

    bad = d[d["_date"].isna() | d["_age"].isna()]
    if len(bad):
        fail("unparseable", bad, "date not MM/DD/YYYY or age not numeric", "unparseable_rows.csv")
    d = d.drop(bad.index)

    fut = d[d["_date"] > as_of]
    if len(fut):
        fail("future_date", fut, f"interview_date after {as_of.date()}", "future_date_rows.csv")

    ref_rows = d[d["structure"].isin(reference)]
    skip = [x.strip() for x in a.skip_visit_checks.split(",") if x.strip()]
    visit_rows = ref_rows[~ref_rows["structure"].isin(skip)]
    dup = visit_rows[visit_rows.duplicated(["structure", "subjectkey", "interview_date"], keep=False)]
    if len(dup):
        fail("duplicate_visit", dup, "same GUID + interview_date twice in one structure",
             "duplicate_visit_rows.csv")
    if "ndar_subject01" in reference:
        subj_keys = set(map(tuple, ref_rows.loc[ref_rows["structure"] == "ndar_subject01",
                                                ["subjectkey", "interview_date", "interview_age"]].values))
        k = list(map(tuple, visit_rows[["subjectkey", "interview_date", "interview_age"]].values))
        orphan = visit_rows[[t not in subj_keys for t in k]]
        if len(orphan):
            fail("visit_not_in_subject", orphan, "(GUID, date, age) has no ndar_subject01 row",
                 "visit_not_in_subject_rows.csv")

    ref = ref_rows.groupby("subjectkey")["_dob_m"].agg(ref_dob_m="min", ref_spread=lambda s: s.max() - s.min())
    shaky = ref[ref["ref_spread"] >= 2].index
    if len(shaky):
        fail("reference_spread", ref_rows[ref_rows["subjectkey"].isin(shaky)],
             "our own structures disagree on implied birth month", "reference_spread_rows.csv")

    ext_mismatch = {}
    for struct in external:
        e = d[d["structure"] == struct].join(ref, on="subjectkey")
        unk = e[e["ref_dob_m"].isna()]
        if len(unk):
            fail("unknown_guid", unk, "GUID has no reference record", f"{struct}_unknown_guid_rows.csv")
        e = e[e["ref_dob_m"].notna()].copy()
        e["acceptable_age_low"] = (e["_month_idx"] - e["ref_dob_m"] - 1).astype(int)
        e["acceptable_age_high"] = (e["_month_idx"] - e["ref_dob_m"]).astype(int)
        mm = e[(e["_age"] < e["acceptable_age_low"]) | (e["_age"] > e["acceptable_age_high"])].copy()
        print(f"{struct}: {len(e)} rows checked, {len(mm)} age mismatches "
              f"({mm['subjectkey'].nunique()} GUIDs)")
        if len(mm):
            mm["months_off"] = np.where(mm["_age"] < mm["acceptable_age_low"],
                                        mm["_age"] - mm["acceptable_age_low"],
                                        mm["_age"] - mm["acceptable_age_high"]).astype(int)
            for struct_, g in mm.groupby("structure"):
                failures.append(("age_mismatch", struct_, len(g), g["subjectkey"].nunique(),
                                 "age outside the window implied by our visit records"))
            mm[["src_subject_id", "subjectkey", "interview_date", "interview_age",
                "acceptable_age_low", "acceptable_age_high", "months_off"]] \
                .sort_values(["src_subject_id", "interview_date"]) \
                .to_csv(os.path.join(out, f"{struct}_age_mismatch.csv"), index=False)
            ext_mismatch[struct] = e

    summary = pd.DataFrame(failures, columns=["check", "structure", "rows", "guids", "detail"])
    summary.to_csv(os.path.join(out, "qc_summary.csv"), index=False)
    print()
    print("PASS" if summary.empty else "FAIL")
    if not summary.empty:
        print(summary.to_string(index=False))
    print(f"\nreports in {out}")

    if a.fix_out and ext_mismatch:
        os.makedirs(a.fix_out, exist_ok=True)
        for struct, e in ext_mismatch.items():
            line1, full = read_nda(paths[struct])
            lo = pd.Series(np.nan, index=full.index)
            hi = pd.Series(np.nan, index=full.index)
            lo.loc[e["_row"].values] = e["acceptable_age_low"].values
            hi.loc[e["_row"].values] = e["acceptable_age_high"].values
            age = pd.to_numeric(full["interview_age"], errors="coerce")
            fixed = np.minimum(np.maximum(age, lo), hi)
            changed = fixed.notna() & (fixed != age)
            full.loc[changed, "interview_age"] = fixed[changed].astype(int).astype(str)
            # verify
            chk = add_month_fields(full).join(ref, on="subjectkey")
            off = chk["_dob_m"] - chk["ref_dob_m"]
            still = (~off.isin([0, 1]) & off.notna()).sum()
            dest = os.path.join(a.fix_out, f"{struct}.csv")
            with open(dest, "w", newline="") as fh:
                fh.write(line1 + "\n")
                full.to_csv(fh, index=False)
            print(f"fix: {struct}: {int(changed.sum())} ages changed, {still} still inconsistent -> {dest}")

    sys.exit(0 if summary.empty else 1)


if __name__ == "__main__":
    main()