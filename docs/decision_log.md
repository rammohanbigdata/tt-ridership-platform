# Decision log

These are the nine questions from the brief, in the same order. For each one I write down what I decided, what I said no to, what it costs us, and what would make me change my mind. The numbers come from running the pipeline on the sample data (Oct 26 to Nov 8, 2026).

| # | Question | What I decided, in one line |
|---|---|---|
| 1 | Run on a schedule, or all the time? | Jobs start when files arrive, do the new work, and stop |
| 2 | How strict should raw be? | Raw keeps everything as it came; checks happen in the next step |
| 3 | How do we tell records apart, and re-run safely? | Each record gets an ID, and we only ever add or update by that ID |
| 4 | Three time zones and the clock change | Keep both world time and local time; report in local time |
| 5 | One clean table for all sources, or one each? | One clean table per source, all in the same shape |
| 6 | A bus changes its seat count. Which count do old trips use? | The count that was true on the day of the trip |
| 7 | Warn, put aside, or stop? | Keep and warn when we can, put aside when we can't, stop only when numbers would be wrong |
| 8 | Late data after October was billed | The billed number never changes; late riders are shown separately |
| 9 | Who can see what, rider privacy, and Genie | Each client sees only its own rows; rider data stays hidden; Genie sees one table |

## 1. Should jobs run on a schedule, or all the time (streaming)?

**Decision.** Jobs start when there is something to do, do only the new work, and then stop.

Each source has its own job. When a file lands in that source's folder, its job starts. It copies the file into the raw table, then cleans it into that source's clean table, but only if the copy worked. For example, a new RideLink file starts only the RideLink job.

The business logic (building the tables people use) is a separate job. It starts by itself when a clean table changes. At 6:30 AM Central, another job checks that every client's data for yesterday arrived, because a job that waits for files can't notice a file that never came.

There is also a "run everything" job for deploys and re-runs. It doesn't do the work itself; it starts the other jobs, and they take turns. So two jobs can never write to the same table at once.

**What I said no to.**

- Streaming, where the pipeline runs all day and night.
- One big job for every source, where one broken file would stop everyone.
- One job for all the reference files, where a bad routes file would block a good clients file.

**The tradeoff.** The sources send one file a day, about 1,700 rows. Streaming would cost money all day, and the data would not arrive any sooner. My first design ran at fixed times (5:00 AM, plus a catch-up at 6:15), but it ran even when nothing had arrived, and late files had to wait. Starting on file arrival costs a few extra runs on days when sources send at different times. Every run only touches the days that changed, never the whole history.

The 7 AM deadline still works. Cedar County is the furthest east, so 7 AM Central comes first. Files that land overnight are ready minutes later, and the 6:30 check leaves time to fix a missing file.

One small cost: after a "run everything", the business-logic job can run twice. The second run writes the same rows again, so nothing is counted twice; a lock to stop it would add more ways to fail.

**What would change my mind.** Someone who needs data within minutes, for example a dispatcher moving buses around, and sources that can send events instead of daily files.

## 2. How strict should raw be when a source changes its files without warning?

**Decision.** Raw accepts everything. It stores every file exactly as it came, with every value saved as text, and it never rejects a file.

The checks happen in the next step, when raw becomes clean. If a file has a new column, that is a warning. If a required column is missing, that batch stops: nothing is added, and the pipeline tries again when a fixed file arrives.

Reference files work the same way. Every version is kept, and a file is stored again only when its content really changed. Every source and its expected columns are written in one settings file, so a new column or a new client is a settings change.

**What I said no to.** Checking strictly at the door, and rejecting any file that looks different.

**The tradeoff.** The ShuttleOps team warned that new fields are coming. In the sample, a new field `door_id` appeared in the Nov 3 file. In the same file, 527 rows started sending rider counts as text (`"7"` instead of `7`). A strict raw step would have stopped the whole morning run on Nov 3, for a change that affects no number. The cost is that problems show up one step later, so the cleaning step must check carefully. It does: text numbers are turned into real numbers, and anything that can't be is put aside.

**What would change my mind.** A written agreement with ShuttleOps about its file format, with version numbers and warning before changes. Then strict checks at the door become cheap and useful.

## 3. How do we tell records apart, and make re-runs safe?

**Decision.** Every stop visit gets an ID, and we only ever add or update by that ID.

- **ShuttleOps:** its `event_id`. The sample had 330 repeated rows, all exact copies; 156 of them were sent again in a later file.
- **RideLink:** client + bus + route + run + stop + local time, mixed into one ID. First we fix stop codes that lost their first zero (`859` becomes `0859`; this happened in 834 rows).
- **Re-runs:** a new record is added; a known record is only updated if its content changed. The day it first arrived is never overwritten. The pipeline also remembers where it stopped last time, so a re-run reads nothing new. Even if that memory is reset, the IDs still stop double counting. A test proves it, and every run checks that no record appears twice.

**What I said no to.** Using RideLink's own `RecordID`. The same stop visit came again under a new `RecordID` 44 times, so using it would bill those visits twice. And one `RecordID` (9807729) was used for two different visits, five days apart, so using it would delete a real visit.

**The tradeoff.** Our RideLink ID assumes two real visits never share the same bus, run, stop and second. That is safe in real life. If RideLink ever sends a correction for the same visit, it updates the old row instead of adding a new one. That is what we want, but it is easy to miss, so we keep a fingerprint of each row's content to show when something changed.

**What would change my mind.** RideLink sending a stable ID of its own, or a flag that marks corrections.

## 4. How do we handle three time zones, files with only local time, and the Nov 1 clock change?

**Decision.** Every event keeps two times: world time (UTC) and the client's local time. It also keeps the local date and hour, and a note on how good the time is. Reports use local time, because "yesterday by hour" means the client's own day.

- **ShuttleOps sends world time.** We turn it into local time using each client's time zone.
- **RideLink sends local time with no time zone.** We read it as Chicago time. On Nov 1, the clocks went back an hour, so 1:00 to 1:59 AM happened twice. Nine Night Owl rows fall in that hour, and the file can't tell which one. We take the first one and mark those rows. Only 2 riders are affected.
- **Broken times:** 7 ShuttleOps events say `1970-01-01`. Their trip ID still has the date in it (for example `R1-20261026-024` means Oct 26), so we keep the date and mark the hour as unknown. Dropping them would lose 32 riders, and October would no longer match the bill.

**What I said no to.** Storing only world time and working out local time later, in every report.

**The tradeoff.** Two times per row take a little more space. In return, every report is simple and the same for every client, and Genie can't get time zones wrong.

**Open question.** Night Owl trips run after midnight, until about 3 AM. We put them on the calendar day, because that matches Finance's bill. Ops might prefer the day the service started. This moves 5 riders on Nov 1, and Cedar County needs to decide.

**What would change my mind.** RideLink adding a time zone to its times, which removes the guessing. Or a client asking for "operating day" reports; then we add a new column instead of changing the existing date.

## 5. One clean table for all sources, or one per source?

**Decision.** One clean table per source, all in the same shape, combined in the curated layer.

ShuttleOps and RideLink each have their own clean table and their own put-aside table. Both tables have the same columns: one row per stop visit. No code is written for one vendor. Each source's settings say which column is which, which time zone it uses, how to tell its records apart, and which fixes it needs. For example, RideLink switches on "add back the lost zero", and ShuttleOps switches on "find the missing stop from GPS". One shared cleaner does the work for both.

**What I said no to.** One shared clean table that both sources write to (my first design), and a "view" that only pretends to combine them. With a shared table, two jobs would write to it at the same time, and a problem in one source would block the other.

**The tradeoff.** Each source owns its own table, so one broken source never blocks another, and a new source just adds a table. Ops and Finance still can't disagree: both read the same combined data, and a check makes sure they match after every run. The cost is that the tables are combined on every run, but only for the days that changed. The shared columns must also stay the same for every source; for example, `door_id` is empty for RideLink.

**What would change my mind.** A source that sends something truly different, for example one summary per trip instead of one row per stop. Forcing that into the same table would hide real differences.

## 6. When a bus changes its seat count, which count do old trips use?

**Decision.** The seat count that was true on the day of the trip. We keep a history of each bus, with the dates each count was valid. Capacity means seats plus standing room.

In the sample, bus 104 went from 30 to 24 seats (wheelchair spaces went from 2 to 4), and bus 112 joined Riverton's route R1 on Nov 2. The bus lists only show the change happened between Oct 26 and Nov 2, so I use Nov 2 as the change date and say so.

**What I said no to.** Using today's seat count for every old trip.

**The tradeoff.** Today's count is simpler, but it quietly rewrites history: October trips on bus 104 would look 25% fuller than they really were. Keeping history needs a date match, and depends on how often we get bus lists. With weekly lists, a change date can be up to six days off.

**What would change my mind.**

- **Daily bus lists, or a change log from fleet management:** the change date becomes exact, with nothing else to change.
- **Ops deciding that "too full" means seats only:** a one-line change, applied to all history.

## 7. For each data problem: warn, put aside, or stop?

**Decision.** Three simple rules:

- **Keep it and warn** when the row can still be used.
- **Put it aside** with a reason, never delete it, when it can't be used.
- **Stop the run** only when the numbers we publish would be wrong.

Every check is saved, every run, so we can see trends. If more than 1% of a file is put aside, the run stops, because that usually means a bad file.

All checks on source data happen once, when raw becomes clean. Raw checks nothing. The checks at the end only test our own results: the combined tables are not empty, no record appears twice, Ops matches billing, a billed month still matches its bill, and every client's data arrived.

| Problem | What we do | Why |
|---|---|---|
| The same record sent twice | Keep one copy, warn | These sources do it often |
| Rider counts sent as text, new fields | Turn into numbers and accept, warn | No number changes |
| 1970 times | Keep, take the date from the trip ID, warn | They are real, billable riders |
| Stop missing but GPS there (258 events) | Use the nearest stop within 150 m, warn | The nearest stop is at most 78 m away; the next one is at least 170 m |
| Bus 9999 not in the bus list (301 riders) | Keep and bill, warn | The riders were real; only the bus list is missing it |
| More people got off than got on | Keep the raw counts; never show fewer than 0 people on board, warn | A counter mistake; billing uses people getting on only |
| Counts that aren't numbers or are negative; unknown client, route or stop; no usable time | Put aside | We can't place or count them |
| A record twice in the final table; Ops doesn't match billing; a billed month changed; too many rows put aside | Stop | Published numbers would be wrong |
| Reference file problems: a repeated stop, a missing column, a bad value | Stop before writing; yesterday's lists stay | A repeated stop would count every rider at it twice |

**What I said no to.** Dropping every row that breaks any rule. We would quietly lose billable riders: 301 from bus 9999 alone, about $557.

**The tradeoff.** Keeping flagged rows means reports include some imperfect rows. So every table shows how many were flagged, for example guessed stops and unknown buses, and people can judge for themselves. Stopping a run is costly (the 7 AM report is late), so we only do it when the numbers would be wrong, not just imperfect.

**What would change my mind.** A warning that keeps growing. For example, if one bus counter's "people off" keeps drifting further above its "people on", that warning becomes a call to the client.

**Kept as they are, on purpose:** buses over 100% full (Riverton's R1 reaches 237.5%), bus 104's seat change, no weekend trips on R2 and R3, and Night Owl trips after midnight. These are all real.

## 8. Late data changes October after Finance billed it. What do people see?

**Decision.** Three billing tables:

- **The billed month (`billing_monthly_closed`):** copied from Finance's bill, saved once, never changed. The close job refuses to overwrite a month.
- **Today's count (`billing_monthly_current`):** the live number, which grows as late files arrive.
- **The late riders (`billing_adjustments`):** riders who first arrived after the month was billed, by the day they arrived.

A check after every run makes sure that billed + late = today's count.

- **Finance** sees the billed number unchanged, plus the late riders. October gained 131 riders ($242.35) after Nov 3.
- **Ops and account managers** see today's count, which is the most accurate.

Using only the files that arrived by Nov 3, our count matches the bill exactly for all three clients (Riverton 21,494, Harbor Health 8,365, Cedar County 2,546). That shows the copy removal and the time rules are right.

**What I said no to.** Changing October's number after the bill went out, and freezing all data at the close, which would leave Ops reports wrong forever.

**The tradeoff.** Two numbers for one month can confuse people. That's why the tables are separate, named for what they are, and labelled on the dashboard. We also save the day each record first arrived, and a test makes sure that date is never overwritten.

**What would change my mind.** Finance's rules. Late riders could go on the next bill, be ignored below some amount, or trigger a new bill above it. The late-riders table supports all three. Choosing is Finance's job, not the pipeline's.

## 9. Who can see each client's data, Riverton's rider request, and what Genie may see

**Decision.**

- **Each client sees only its own rows.** A filter on every client table checks which group the reader is in. Internal Ops and Finance see all clients; each client's team sees only its own; account managers see only their own clients. Who reads which client is stored in two small lists, so adding a client's readers is one row and one group. Dashboards must use each viewer's own login, because a shared login would skip the filter.
- **Rider data is locked.** Badge taps, with email and badge ID, live in their own tables, and no one has read access by default. Email and badge ID are hidden unless the reader is approved. Badge data feeds no dashboard and no Genie.
- **Genie sees one table,** `route_day_capacity`, with agreed meanings, for example "too full" means more people than seats plus standing room. Genie runs as the person asking, so the client filter still applies.
- **Riverton's list of frequent riders: no, for now.** A list of named riders is personal data used for a new purpose. It needs a written reason, a privacy review and Riverton's own approval. Riverton can run its survey from its own ID system, which already knows who its riders are.
- **Riverton's student / faculty / staff split: later, not never.** The data can't support it yet: 1,798 of 1,800 badges change type between taps, and every email starts with "student". Once Riverton fixes its data, we can offer totals by type, with very small groups hidden.

**What I said no to.** A separate workspace or catalog for each client (three times the work for three pilots), and letting Genie read the clean tables, where it would see rider-level and unchecked data and make up its own meanings.

**The tradeoff.** Shared tables with filters are cheaper and grow to many clients, but the filters and dashboard settings must be right. So they are reviewed like code, and the governance file includes test queries to run as each group. Saying no to the rider list may disappoint a pilot client, but saying yes risks a privacy problem that could end the product.

**What would change my mind.**

- **A contract that says data must be fully separate:** move to one catalog per client.
- **An approved, written reason to look at single riders:** the locked rider tables and hidden columns already support it.

## Open questions for the business

The data can't answer these; a person has to decide. The pipeline already works with the assumption shown, so nothing waits, but each answer changes a number or a promise.

| # | Who decides | Question | What we assume for now | What it changes |
|---|---|---|---|---|
| 1 | Finance | Late riders after a month is billed: put them on the next bill, ignore small amounts, or send a new bill? | Shown separately; the billed month never changes | October: +131 riders, $242.35 |
| 2 | Finance | Is $1.85 per rider the same for every client, and can it change in the middle of a month? | One rate, from the bill | Billing amounts |
| 3 | VP Operations | Does "too full" mean more people than seats, or more than seats plus standing room? | Seats plus standing room | Which routes Genie calls too full |
| 4 | VP Operations | How will each client's team see its report: a Databricks login, a portal, or email? | A Databricks dashboard, each viewer with their own login | Whether clients stay separated outside Databricks |
| 5 | VP Operations | What does "real time, eventually" mean: minutes, an hour, or a few times a day? | Daily, ready to speed up | Cost, and what the sources must send |
| 6 | Riverton | When a badge's type differs between taps (1,798 of 1,800 badges), which type is right? | Totals by type are held back | Whether the student / faculty / staff split can go out |
| 7 | Riverton | What is the frequent-rider list for, who approved it, and could you run the survey from your own ID system? | Not made in v1 | Privacy review |
| 8 | Harbor Health | What is bus 9999? It carried 301 riders on Nov 4 and isn't in the bus list | Counted and billed; how full it was is unknown | The bus list; Nov 4 occupancy |
| 9 | Cedar County | Do Night Owl trips after midnight belong to the day before? | Calendar day (matches the bill) | 5 riders on Nov 1; daily totals |
| 10 | Cedar County | Can the RideLink file include a time zone, or a stable record ID? | Local time, first 1 AM on Nov 1; our own ID | Removes the clock-change guess and our own ID |
| 11 | ShuttleOps team | What time do the daily files arrive, and can new fields come with a warning or a version number? | Files arrive before 6 AM Central | The 7 AM promise; how format changes are handled |
| 12 | Fleet management | How often can you send bus lists, and with the date each change starts? | A change starts on the date of the bus list | Bus 104's change date could be up to 6 days off |
| 13 | RideLink vendor | Can the file include a client code, or use a file name per client? | The client comes from the start of the file name, set in the config | Adding a second RideLink client |
