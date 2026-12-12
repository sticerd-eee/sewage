# Downloading the LexisNexis Candidate Articles

Use your own LSE account and the same computer each day. Please skip manual Nexis
downloads on days you run the script. They use the same allowance.

## Before your first run

1. Update your copy of the repository and make sure `uv` is installed.
2. Check that `data` links to the shared Dropbox folder
   ([README, step 3](../README.md#project-workspace-setup)).
   On Windows, if the link is missing, open Command Prompt in the repository folder
   and run `mklink /J data "<your Dropbox>\sewage\data"` with your Dropbox path.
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
each, at least 30 minutes apart. It closes the browser and prints a total when done.
The files and progress logs go straight to Dropbox. Please leave them where they are.

## If something goes wrong

- **Interrupted?** Once the script has stopped, run the same command again. It skips
  completed dates and may wait before resuming. An interrupted request can use a slot.
- **Nexis refused a request?** Let the script retry. If it stops after repeated
  refusals, try again tomorrow.
- **Counts disagree, a single day exceeds 500 articles, or an error keeps coming back?**
  Send Jacopo the dates and the terminal message.
