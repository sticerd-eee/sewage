# Downloading the LexisNexis Candidate Articles

Use your own LSE account and the same computer each day. Please skip manual Nexis
downloads on days you run the script. They use the same allowance.

## Before your first run

1. Update your copy of the repository and make sure `uv` is installed.
2. Check that `data` links to the shared Dropbox folder. If it does not, follow
   [step 3 of the README](../README.md#project-workspace-setup), which has the
   commands for Windows.
3. Let Dropbox finish syncing. Check that your name is in
   `data/raw/lexis_nexis/candidate_articles/blocks.csv`. If it’s missing, tell Jacopo.

## Each day

Plug in your laptop and allow about 2¼ hours. Open a terminal in the repository
folder and run this once.

```bash
uv run python scripts/python/01_data_ingestion/download_lexis_nexis_candidate_articles.py
```

1. The first time, type your name when asked. The script remembers it and may take
   a few minutes to install its browser.
2. Sign in to LSE in the browser if asked. If Nexis opens straight away, you’re all set.
3. Keep the laptop awake, online and open. You can use other apps. Leave the terminal and
   the script’s browser window open.

Long pauses are normal. The script makes up to five downloads of up to 500 articles
each, at least 30 minutes apart. A run that carries on past midnight starts the next
day's five. It closes the browser, prints a total and says when you can run again.
The files and progress logs go straight to Dropbox. Please leave them where they are.

## If something goes wrong

- **Nexis reports failed documents?** When the ZIP's document list accounts for
  every result, the script marks the dates complete and continues. It records
  missing titles and their source, dates and ZIP in `failed_articles_<name>.csv`
  for later recovery. If Nexis cuts the list short, the failures are logged with
  an unknown title. Normal runs also check previous short deliveries and log
  their failures. Leave the ZIPs in place. Repeated attempts count towards the
  daily limit, but the saved articles count only once in `--status`.

- **Lost connection?** The script waits and searches again, for up to two hours.
- **A download never arrived?** After 30 minutes the script counts the request as one
  of the day's five and carries on after the usual wait.
- **Interrupted?** Once the script has stopped, run the same command again. It skips
  completed dates and may wait before resuming. An interrupted request can use a slot.
- **Nexis says searches are throttled?** The script stops. Try again tomorrow.
- **Nexis refused a request?** Let the script retry. If it stops after repeated
  refusals, try again tomorrow.
- **Counts disagree, a single day exceeds 500 articles, or an error keeps coming back?**
  Send Jacopo the dates and the terminal message.
