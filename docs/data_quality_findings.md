# Data quality findings

These are the problems we found in the sample data (bus trips from Oct 26 to Nov 8, 2026). Every number below comes from the pipeline itself. You can see every check in [`results/dq_results.csv`](../results/dq_results.csv).

**Where the checks run.** Files are first copied into the raw tables exactly as they arrived. Nothing is checked there. All checks on the data happen in the next step, when raw data becomes clean data. A few extra checks at the end make sure our own results add up.

**What the pipeline can do with a problem row**

| Action | What it means | Example |
|---|---|---|
| Keep it | The row is fine to use. We add a warning so people know. | A bus with no seat count: we still count its riders. |
| Fix it and mark it | We can repair the row safely, so we fix it and mark it as fixed. | Stop code `859` becomes `0859`. |
| Put it aside | The row cannot be used. We move it to a separate table with the reason. We never delete it. | A trip for a client we don't know. (None in this sample.) |
| Stop the run | Something is so wrong that the numbers would be wrong. We stop and send an alert. | A file is missing a column. |

**Data error or real?** A *data error* means the data is wrong. A *real* item means the data looks strange, but it is true, so we must not change it.

## 1. The same thing was sent twice

- **What it is:** A system sent the same record again. If we counted both copies, we would count the same riders twice.
- **Example:** ShuttleOps sent 156 events again in a later file, exactly the same as before.
- **How we find it:** Every record gets an ID. If a new record has an ID we have already seen, it is a copy.
    - ShuttleOps: its `event_id`.
    - RideLink: bus + route + run + stop + time (RideLink's own `RecordID` is not reliable).
    - Badge taps: badge + bus + second.
    - A reused `RecordID`: one `RecordID` that points to two different stop visits.

| # | Problem | Source | Rows | What the pipeline does | Data error or real? |
|---|---|---|---:|---|---|
| 1 | The same bus stop event was sent more than once | ShuttleOps | 330 extra rows | Keeps one copy, matched by its `event_id` | Data error |
| 2 | The same stop visit was sent again with a new `RecordID` | RideLink | 44 extra rows | Keeps one copy, matched by bus, route, run, stop and time | Data error |
| 3 | One `RecordID` was used for two different stop visits (ID 9807729, on Oct 28 and Nov 2) | RideLink | 1 ID, 2 rows | Never uses `RecordID` to match visits; adds a warning | Data error |
| 4 | The same badge tapped on the same bus in the same second, saved under two tap IDs | Badge taps | 2 extra rows | Keeps one copy | Data error |

## 2. The time is wrong

- **What it is:** An event has a time we can't trust, so it could land on the wrong day or the wrong hour.
- **Example:** 7 ShuttleOps events say they happened on `1970-01-01`, which is impossible. A broken clock on the device usually causes this.
- **How we find it:**
    - Broken time: it can't be read, or the year is before 2000.
    - Hour that happened twice (RideLink): we change the local time to world time (UTC) and back. If the same clock time also shows up one hour later, that hour happened twice.
    - Hour that never happened: changing it back gives a different time.

| # | Problem | Source | Rows | What the pipeline does | Data error or real? |
|---|---|---|---:|---|---|
| 5 | The time is `1970-01-01 00:00` | ShuttleOps | 7 rows, 32 riders | Keeps the row. Takes the day from the trip ID (for example `R1-20261102-001` means Nov 2). The hour stays unknown. Adds a warning | Data error |
| 6 | On Nov 1, clocks went back one hour, so 1:00–1:59 AM happened twice. RideLink files don't say which one | RideLink | 9 rows, 2 riders | Assumes the first 1 AM (before the clock change) and marks the row | Limit of the source |

## 3. A value is missing or in the wrong shape

- **What it is:** A value is missing or written the wrong way, but we can repair it.
- **Example:** RideLink writes stop `0859` as `859`, so it does not match our stop list until we add the zero back.
- **How we find it:**
    - Missing stop: the stop field is empty. If the GPS position is there, we take the closest stop on the same route, but only if it is within 150 m.
    - Lost zero: the stop code is shorter than 4 characters.
    - Count sent as text: the number is inside quotes in the original line (`"7"`). If text can't become a number, the row is put aside.

| # | Problem | Source | Rows | What the pipeline does | Data error or real? |
|---|---|---|---:|---|---|
| 7 | The stop is missing, but the bus GPS position is there | ShuttleOps | 258 events | Picks the nearest stop on the same route, only if it is within 150 m. In fact it was always within 78 m, and the next stop was at least 170 m away. Marks the stop as "guessed" | Data error, fixable |
| 8 | The stop code lost its first zero (`859` instead of `0859`) | RideLink | 834 rows | Adds the zero back before matching the stop | Data error |
| 9 | The number of riders was sent as text (`"7"` instead of `7`), starting with the Nov 3 file | ShuttleOps | 520 events (527 rows with copies) | Turns the text into a number (none failed). Adds a warning, because the source changed its format | Data error (format changed) |

## 4. It does not match our reference lists

- **What it is:** A record points to a client, route, stop or bus that is not in our lists.
- **Example:** Bus 9999 carried 301 riders for Harbor Health on Nov 4, but it is not in the bus list, so we don't know how many seats it has.
- **How we find it:** We look up every client, route, stop and bus in our lists.
    - Client, route or stop not found: the row is put aside, because we can't tell where it belongs.
    - Only the bus not found: we keep the row and add a warning, because the riders were real.

| # | Problem | Source | Rows | What the pipeline does | Data error or real? |
|---|---|---|---:|---|---|
| 10 | Bus 9999 is not in the bus list (Harbor Health, Nov 4, routes H1 and H2) | ShuttleOps | 125 stop visits, 301 riders | Keeps the rows and bills the riders. Can't show how full the bus was (no seat count). Adds a warning, and we ask Harbor Health | Missing list data |

## 5. The numbers don't add up

- **What it is:** The numbers from the counter on the bus don't make sense.
- **Example:** On some trips, the counter says more people got off than ever got on.
- **How we find it:** We go through each trip stop by stop. We add the people who got on and take away the people who got off. That gives the number of people on the bus.
    - Below zero: the counter made a mistake.
    - We also compare it with the seats and standing room, to see how full the bus was (see #17).

| # | Problem | Source | Rows | What the pipeline does | Data error or real? |
|---|---|---|---:|---|---|
| 11 | More people got off than got on, so far in the trip | ShuttleOps | 370 stop visits | Keeps the raw counts. In reports, the number of people on the bus never goes below 0. Adds a warning | Device error |

## 6. Data arrived late, or is still missing

- **What it is:** Files arrive late, or some stops of a trip have not arrived yet. This is normal, but nothing may be counted twice.
- **Example:** After Finance closed October on Nov 3, files still brought 131 more October riders.
- **How we find it:**
    - Late event: its file arrived 2 or more days after the trip.
    - Incomplete trip: it visited fewer stops than its route has.
    - Late after the month closed: today's count minus the number Finance invoiced.

| # | Problem | Source | Rows | What the pipeline does | Data error or real? |
|---|---|---|---:|---|---|
| 12 | Some trips are missing stops | Both | 88 of 3,740 trips | Marks the trips as incomplete. Most fill in when late files arrive | Late or missing data |
| 13 | Events arrived 2 to 6 days after the trip | ShuttleOps / RideLink | 534 / 83 events | Adds them and recalculates only the days they belong to. A closed month is never changed | Normal (late data) |
| 14 | October riders arrived after Finance closed October | Both | 131 riders ($242.35) | Shows them to Finance as a separate adjustment. The closed October number stays the same | Normal (late data) |

## 7. Rider (badge) data problems

- **What it is:** Problems in Riverton's badge taps from student ID cards. This data has personal information, so email and badge ID are hidden from everyone except approved people.
- **Example:** For 1,798 of 1,800 badges, the rider type (student, faculty or staff) changes from one tap to the next.
- **How we find it:**
    - Rider type changes: for each badge, we count the different rider types across its taps. More than one means the data disagrees with itself.
    - Email problem (#16): found by looking at the data. There is no automatic check for it.

| # | Problem | Source | Rows | What the pipeline does | Data error or real? |
|---|---|---|---:|---|---|
| 15 | A badge's rider type changes between taps | Badge taps | 1,798 of 1,800 badges | Does not report riders by type. We ask Riverton which type is right | Data error |
| 16 | Every email starts with `student…@`, even for faculty and staff | Badge taps | 34,073 rows | Supports #15. Emails are hidden | Data error |

## 8. Things that look wrong but are real

- **What it is:** Things that look strange but are true. We keep them as they are, because "fixing" them would hide real problems from the people who need to see them.
- **Example:** A Riverton bus was 237% full: 57 people on a 24-seat bus. That is real crowding, not a mistake.
- **How we find it:**
    - Crowding: the number of people on the bus compared with its seats and standing room.
    - Bus changes: comparing the bus lists by date.
    - New field: a file has a field we don't expect.
    - Weekend schedule and late-night runs: found by looking at the data.

| # | What we see | Proof | Why we don't change it |
|---|---|---|---|
| 17 | Riverton's route R1 is very crowded | 323 stop visits over capacity. The fullest was 237.5% (57 riders on a 24-seat bus, Nov 7 at 8 AM), mostly at 8 AM and noon | Cutting it to 100% would hide the most useful fact in the data |
| 18 | Bus 104 went from 30 to 24 seats (more wheelchair spaces: 2 became 4) | Bus lists from Oct 26 and Nov 2 | A real change. We keep both versions, so October uses the old seat count |
| 19 | Bus 112 was added to route R1 on Nov 2 | New in the Nov 2 bus list; its first trips are on Nov 2 | A real change, probably because R1 is crowded (#17) |
| 20 | Routes R2 and R3 have no weekend trips | No trips on Oct 31, Nov 1, Nov 7 or Nov 8 | That is the schedule, not missing data |
| 21 | The Night Owl bus runs after midnight (until about 3 AM) | Late runs are dated the next calendar day | Real service. We use the calendar day, which matches the invoice, and asked Cedar County which day they want |
| 22 | ShuttleOps added a new field, `door_id` | In 10,597 rows, starting with the Nov 3 file | The ShuttleOps team told us about it, so we added it to the expected fields |

## 9. Checks that found nothing this time (still running every day)

These checks found no problems in the sample, but they still run on every new file:

- Clients, routes or stops we don't know
- Rider counts that are not numbers, or are below zero
- Times we can't read, or times that never happen (the hour skipped in spring)
- Stop names that don't match the stop code
- A date that does not match the date in the trip ID
- Extra columns in a file
- Rows put aside: 0 (we stop if more than 1% of a file is put aside)

**Rules that must always be true about our own results** (checked after every run):
- Each stop visit is stored once.
- No clean row is missing a required value (such rows are put aside before they reach the clean tables).
- Total riders in the Ops tables equal total riders in billing.
- A closed month still equals the invoice.
- Today's count = the closed number + the late adjustments.
