# report.pdf: outline

One PDF named `report.pdf` in the root of the repository, **four pages at most**, written from
what was built. These six headings, in this order:

| Heading | What it must show | Who writes it |
|---|---|---|
| 1. Design in one diagram | The three programs, the machines they run on, every connection, where the job table and the journal live | Alimov Azizbek |
| 2. The protocol | Every message, one line each: its name, its fields, who sends it, the answer. How the answer to `fetch` ends | Muxiddinov Sardorbek |
| 3. The policy and a trace that proves it | The policy in two sentences and a trace from a real run that shows it doing what is claimed | Muxiddinov Sardorbek |
| 4. Part 2: the journal | The line format; what the server does at restart, in order; one command that must not run twice, and why | Alaverdyan Yuriy |
| 5. One real failure | Something that went wrong, with our own log lines, how the cause was found, what was changed | Everyone sends notes; Alimov Azizbek assembles |
| 6. Who owns what | A table: every declared component and its owner. Must agree with `README.md` | Alimov Azizbek |

## Notes collected during the work

Add here, as things happen (date, what happened, the log lines, the cause, the fix):

- Failures worth section 5:
- Traces taken from real runs (paste the `DISPATCH` lines):
- Commands that must not run twice (candidates):
