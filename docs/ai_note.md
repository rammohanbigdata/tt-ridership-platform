# How I used AI, and where it went wrong

I used an AI helper (Claude Code) like a fast assistant. It looked at the data files with me, wrote code and tests, and wrote first drafts of these documents. I never trusted its work just because it looked right. I checked it every time, and the big decisions were mine.

## How I checked the AI's work

I used five simple checks. Each one has a real example from this project.

- **1. Match a number we already trust.** If our count matches a number someone else made, the counting is right. *Example:* In October, Finance billed 21,494 riders for Riverton, 8,365 for Harbor Health and 2,546 for Cedar County: 32,405 in all. Using only the files that had arrived by Nov 3, our pipeline counted exactly the same for each client. If the AI had counted a copy twice, or used the wrong time zone, these numbers would not match.
- **2. Run it twice.** A second run with no new files must change nothing. *Example:* The second run should find 0 new rows. Once, it said it threw away 330 copies. That is how I found mistake 1 below.
- **3. Feed the files one day at a time.** Files really arrive day by day, so I tested it that way too. *Example:* October's billed number stayed at 32,405 even after late files came in. The 131 late riders (worth $242.35) showed up on their own, as an adjustment for Finance. This check also found mistake 2.
- **4. Compare before and after.** After every big change, the tables must stay the same. *Example:* When one cleaner replaced the separate code for each bus system (mistake 5), I compared every row: all 20,731 ShuttleOps stop visits, 3,285 RideLink stop visits and 34,071 badge taps were exactly the same.
- **5. Read the code myself.** Some problems only show up when you read the code. *Example:* Reading it showed that two jobs could write to the same table at once (mistake 3), and that bad files were being thrown away (mistake 4). No test had failed for either one.

## 7 times the AI was wrong

| # | What went wrong | How I noticed | What I changed |
|---|---|---|---|
| 1 | It wrote down the time using my laptop's clock instead of world time. So every new run thought it had never run before, and cleaned all the data again. | I ran it twice. The second run should find nothing new, but it said it threw away 330 copies. | It now writes the time in world time. A test runs everything twice and checks that nothing changes. |
| 2 | The report needed Finance's bill, but the bill only comes on Nov 3. So the report would crash every morning before that. | I played the files one day at a time. The days before Nov 3 failed. | The report now says "not ready yet" until the bill arrives. |
| 3 | Two jobs could write to the same table at the same time, like two people writing on one page. | I asked: "What happens if both run at once?" | Now one job only starts the others, and they take turns. |
| 4 | It threw away bad files in the first step. My rule was: keep every file exactly as it came. | I checked the code against my own rules. | Every file is kept now. The checks happen in the next step. |
| 5 | It wrote different code for each bus system. I wanted one tool for all of them. | I saw bus system names in the file names. | One cleaner now reads each system's settings from one settings file. The tables came out exactly the same. |
| 6 | It kept adding extra parts, and the project got too big. | I went through the code one folder at a time. | I took out every part the task did not need. |
| 7 | The code worked on my laptop but crashed on Databricks. One empty date stopped the whole job. | The first run on Databricks failed. | A bad value now becomes "empty" and gets flagged, instead of stopping the job. |
