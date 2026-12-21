# Importing DATEV account data

Three scripts in `accounting_tools/` write the master-data number tables of
Hitobito from DATEV files. Moss records do not go through them: the
Synchronisation of the Hitobito app reads Moss and links each number to its
Moss record.

| Script | Table | Files |
|---|---|---|
| `import_ledger_accounts.py` | `wsjrdp_ledger_accounts` | DATEV Sachkonten export (`.xlsx`, or `.csv` with `Konto von`); Hitobito CSV `number,name,short_name` |
| `import_personal_accounts.py` | `wsjrdp_personal_accounts` | DATEV `Debitoren/Kreditoren` DTVF export |
| `import_cost_centers.py` | `wsjrdp_cost_centers` | DATEV KOST-Stammdaten report (`.xlsx`) |

Each script logs its plan first and writes only after that, with
`--dry-run` and `--rollback-for-testing` as usual
([writing_import_scripts.md](writing_import_scripts.md)).

## Numbers

- The Sachkontenlänge comes from the latest DATEV batch in Hitobito (5 if
  there is none). Ledger account numbers get leading zeros up to it.
- A personal account number has one digit more. Such a number aborts a
  ledger import; any other number aborts a personal-account import.
- A number that is not only letters and digits, or that is on more than one
  row of a file, is skipped with a warning.

## Personal accounts

- An empty name keeps the stored name. Any other empty field clears the
  stored value.
- IBAN and BIC come from the bank slot marked `Kennz. Hauptbankverb.`.
  Without exactly one marked slot both are empty. All slots also stay in
  `other_datev_columns`.
- A name that equals the stored name after the CP1252 transliteration does
  not overwrite it.

## When a number was seen in DATEV

`datev_seen_at` of every number in a DATEV file becomes the creation time of
that file, when that time is newer:

- a DTVF file: the header field `Erzeugt am` (German local time);
- an `.xlsx` file: its property "created";
- other files: the modification time.

The value is stored as UTC and does not change `updated_at`. After the
import the script logs the stored numbers that the file did not contain. It
does not change their `status`; that is done in Hitobito.
