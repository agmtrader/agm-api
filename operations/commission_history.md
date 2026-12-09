# Historical commissions: stage 1

Owner authorized December 8, 2026; tracking: https://github.com/agmtrader/agm-api/issues/326.

The historical copy is in AGM Database (`wfpjtkifugvwghfifevc`). Stage 1 imported
and verified it while leaving readers on Drive. The owner subsequently authorized
direct replacement of the two existing report readers (API issue 327).
Current API source reads sealed Supabase history through the same GET routes and
response contract. There is no source flag or Drive fallback. Dashboard components
and filters are unchanged. There is no monthly posting endpoint, invoice
generation or payment state. Reader changes require application release; applied
database migrations alone do not switch the hosted API.

## Records and source fidelity

`public.commission_history_imports` records the original file ID/name, worksheet,
file SHA-256, Drive version/modification time/size, complete source column list,
expected count, exact amount sum and ordered row digest. Database time and
session identity attribute the import to the administrative operation, rather
than to Cris. The authorization note identifies the owner-approved operation.

`public.commission_history_rows` preserves every materialized reporting field in
both exact canonical JSON text and typed JSONB, along with its original Excel row
number. The header is row 1; source data starts at row 2. Account, advisor,
beneficiary, close date and unrestricted-precision numeric amount have checked
typed columns for later readers. Empty strings and nulls stay distinct. Original
formulas/formatting remain in the original XLSX, identified by its file hash;
this copy preserves their cached/materialized reporting results.

No duplicate source occurrences are removed. `Beneficiary (Calculated)`, EOM,
legacy AdCo codes, notes and unused columns remain in the payload. Historical
currency is NULL: neither source worksheet provides a currency field. No FX,
rounding, beneficiary remapping, current advisor joins or override recalculation
is performed. Older accounts/labels do not require current directory matches.

One baseline per commission type is enforced. A changed source cannot silently
create a second overlapping baseline. Such a replacement requires a separately
reviewed migration. Source row identity prevents identical retries from adding
rows. Conflicting rows fail without changing existing data. Verified rows and
provenance are immutable; delete/truncate is blocked. A header is loading until
all row, count and amount checks pass, then it is verified and sealed.

RLS is enabled and all raw-table privileges are revoked from PUBLIC, anon,
authenticated and service_role. The invoker-only import functions are private
under `agm_accounting`, use a fixed pg_catalog search path and have no grants to
those roles. The advisor's RLS-without-policy notices are intentional for this
administrative copy; no browser/Data API access is intended.

## Execution and resumption

Use the connected Supabase tools for schema/data work; do not add database
credentials to commands. `commission_history.sql` is the canonical operational
schema, matching this repository's other reviewed SQL operations. The hosted
migrations are `commission_history_stage_one` and
`commission_history_source_column_order`; the latter specifies C collation for
source column order. The Supabase CLI is not installed in this checkout.

1. For an initial import/reproduction, retain the original Drive-era responses
   (or an independently approved materialization of the original worksheets).
   Current GET reports are Supabase-backed once the replacement is deployed;
   they cannot serve as the sole independent Drive baseline. Private saved
   responses are source inputs, not checked-in fixtures. Keep private workbooks/
   rows out of Git. The metadata action still independently reads original Drive
   bytes and worksheet values and compares them with the supplied baseline.
2. From the repository root, run the following with the API interpreter and
   bytecode disabled. `metadata` only reads Drive and checks that the current
   original worksheet exactly matches the saved API response. It compares the
   same full metadata before/after downloading and hashes original bytes.

   ```sh
   PYTHONDONTWRITEBYTECODE=1 venv/bin/python -B -m operations.commission_history_import metadata --kind brokerage --report-json /absolute/private/report-response
   ```

   Repeat for management. Review the returned metadata. `controls` calculates
   source row counts, exact totals, duplicate occurrences and ordered digests
   without network access. No input files are modified or exported.
3. Generate `begin` SQL with that same `--report-json` and the reviewed metadata
   supplied to `--metadata-json`. Execute via Supabase and read back its ID and
   `metadata_matches`. Stop if false. Never change existing provenance to fit a
   different source. On a true replay this returns the original header.
4. Generate `batch` SQL using the returned `--import-id`, `--offset` and
   `--limit 1000`. Execute sequential bounded batches through Supabase, inspecting
   every result. The function allows at most 2,000 rows per call. Track inserted
   and already-present rows. After an uncertain result, inspect stored rows before
   continuing; never assume completion from a tool timeout.
5. Independently SELECT ordered `source_row_number`, `source_payload_text` and
   typed-column/payload equality checks back from the database in 1,000-row
   ranges. Compare every row to the corresponding `rows` action output from the
   original response, including count and ordering. Do not parse JSON numbers
   through a binary float during comparison. `reconcile` generates independent
   source aggregates by month, account and beneficiary; every mismatch count
   must be zero. Check duplicate multiplicities separately.
6. Call `agm_accounting.verify_commission_history_import(import_id)` via the
   connector. It locks the header, recomputes the ordered SHA-256, count and exact
   numeric sum from all stored rows, and seals only a complete matching import.
   Calling it again is read-only for an already verified import.
7. Verify exact replay inserts zero rows; conflicting retries, updates, deletes
   and truncation must fail. Check RLS/table/function grants. Read both existing
   reporting routes again and compare with the original Drive baseline. A later source
   change is a new review item, not an instruction to overwrite this history.

All CLI actions print metadata/data/SQL to stdout and make no database writes.
Use `--help` for the precise action arguments. Do not apply the schema twice to
an existing database; inspect the hosted migration state first.

## December 8 verification

Original bytes and each cached worksheet row matched fresh reporting responses.
Brokerage file version 8: SHA-256
`b36f01c83d5d891adc71182b7bb7e1b1f2d1991fce1bd6a4703c64c85aab7536`.
Management file version 11: SHA-256
`5ecc6165e5f24687255d623aeebee653ecf17b86785c3d64cd2103c7e714477d`.

| Kind | Verified rows | First close date | Last close date | Exact source amount sum | Extra identical source occurrences |
| --- | ---: | --- | --- | --- | ---: |
| Brokerage | 12584 | 2018-06-30 | 2026-10-31 | 806188.9756490697326916256 | 66 |
| Management | 16936 | 2018-02-28 | 2026-10-31 | 990404.658287739086960260 | 12 |

All 29,520 rows were independently read back and compared with zero payload,
position or typed-column mismatches. All 496 brokerage and 351 management
month/account/beneficiary aggregate groups matched. Negative and zero rows were
preserved. Source row digests are respectively
`87b88f75d6d1bb0149878b9f3d92499d460287311b94bf07960aa597f0c9995e`
and `8628964279a2f5a9cdd95bb34b3892c253b6469a1647af2095f605293a01a117`.
Both imports are verified. Raw-table grants for anon/authenticated/service_role
are absent. No current override, invoice, Drive file or report reader was changed.
The actual raw SELECT attempts for all three roles were denied; function grants
are absent and all three functions remain security invoker. Conflicting retry,
row/provenance update, row delete and table truncate probes were rejected.
Provenance replay returned the original verified import IDs and matching
metadata. Subsequent live GET responses matched the complete pre-import arrays.
Python syntax/CLI/precision/batch checks and repository/register checks passed.
Schema/import/docs are local uncommitted changes; the two hosted migrations and
the data import are applied. No application deployment or dashboard change was
performed or required for this isolated copy.

## Direct reader replacement (API 327)

After stage 1 the owner authorized changing the existing routes directly. Both
read `commission_history_imports` and ordered `commission_history_rows` in one
read-only SQL statement. Only verified imports whose receipt/count, contiguous
row identities and recomputed full row digest match are returned. Missing,
loading or incomplete/corrupt history produces HTTP 503 rather than an empty or
partial success. Original JSON payloads are decoded with the existing numeric
JSON contract; dates, blanks, nulls, original beneficiaries and all source fields
are preserved. No source file is accessed by these readers. Client Fees and
monthly override previews remain separate and retain their existing source.

Both historical tables are declared in the API metadata. Deployment schema
validation compares complete unique-constraint column groups so a composite
source identity is not mistaken for three independent unique columns. This
declaration/validation change creates or alters no database objects. The full
read-only schema preflight passed against the already-migrated database.

December 8 reader verification: the actual local app bootstrap, JWT middleware
and both existing Flask routes were exercised against the real Supabase data.
AA and Cris each received all 12,584/16,936 original rows with complete field,
value and ordering parity against the Drive-era responses, including numeric
JSON amounts. Anonymous requests returned 401 and an actual non-reporting user
received 403. A fail-on-access Drive sentinel was never called.

Actual route outputs were passed into the unchanged dashboard normalization,
Monthly statement, TTM, Summary and Since Inception helpers. Full selection,
advisor/account/type/month intersections and empty results matched the original
baseline. This is local route/consumer verification, not hosted deployment or a
new normal signed-in browser acceptance claim.

Read-only source-derived fault probes exercised missing, loading, truncated,
receipt count/digest mismatch, invalid source position, missing payload and
changed payload cases through both authenticated routes: all returned explicit
503 with no Drive fallback. Fault records were held in memory; sealed database
records were not modified. The unique-constraint regression rejected separate
unique columns having the same flattened column set as the real composite
identity. Full schema preflight passed in 74.325 seconds; changed Python modules,
diff checks and complete process-register CSV validation passed. No new database
migration, data change, source flag, frontend change or deployment was required
for this local implementation. API issue 327 records completion; release remains
separate and the latest source/docs changes remain uncommitted/unpushed.
