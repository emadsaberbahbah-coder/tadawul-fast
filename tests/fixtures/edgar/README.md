# Genuine EDGAR headers (review of 335ae6cc, R1)

Four files copied byte for byte from the SEC's public archive on 18 Dec 2026, used by
`tests/test_research_catalyst_edgar.py` to prove that `scripts/research_catalyst_edgar.py` reads both header layouts
EDGAR serves, and reads them the same way.

| File | Source | SHA-256 |
|---|---|---|
| `0000939057-26-000326.header.txt` | `https://www.sec.gov/Archives/edgar/data/1010470/000093905726000326/0000939057-26-000326.txt`, from `<SEC-DOCUMENT>` to `</SEC-HEADER>` inclusive | `7e50bea6e0e3a7ee2630baa05c03b02b94137de90db1085d3542ea09d28d79fb` |
| `0000939057-26-000326.hdr.sgml` | `https://www.sec.gov/Archives/edgar/data/1010470/000093905726000326/0000939057-26-000326.hdr.sgml`, whole | `acfb35502dd178c270f2dd9ef1e9bc69effd75c8f8c5ddcd9307752665133c06` |
| `0001273348-26-000016.header.txt` | `https://www.sec.gov/Archives/edgar/data/1102238/000127334826000016/0001273348-26-000016.txt`, from `<SEC-DOCUMENT>` to `</SEC-HEADER>` inclusive | `acc4fa075d3383f1662ec20df1b6e77a078d021acee42f9387d1f4071697172a` |
| `0001273348-26-000016.hdr.sgml` | `https://www.sec.gov/Archives/edgar/data/1102238/000127334826000016/0001273348-26-000016.hdr.sgml`, whole | `90a15dff4fe8fdff3dd14b00882f2a1f47e520b7aa8a7fbdff0072f4717d3ff9` |

- The 8-K (filed 17 Dec 2026, accepted 16 Dec 2026 17:32:34 Eastern) carries two ITEM INFORMATION descriptions; its
  `.hdr.sgml` carries the same items as numbers (5.04, 9.01), which pins the description-to-number mapping.
- The SCHEDULE 13D/A (filed and accepted 17 Dec 2026) carries a SUBJECT COMPANY and a FILED BY party, each with its
  own FILING VALUES form type.
- Headers only. The document bodies are not kept here: the 8-K's twelve documents run to 143 KB, and the 13D/A's
  cover page names private individuals with their telephone numbers, which this public repository does not
  republish. The tests append synthetic document blocks to the genuine headers to exercise the whole submission path.
- Neither filer nor subject is a holding of the portfolio.
