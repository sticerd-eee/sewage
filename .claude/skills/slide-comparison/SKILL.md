---
name: slide-comparison
description: Compare a Beamer deck on Overleaf with a proposed version in one side-by-side PDF with changes in red, then write the approved version to Overleaf.
disable-model-invocation: true
argument-hint: "[deck] [part of the deck] <topic>  |  write <topic>"
---

# /slide-comparison

Show the user what a proposed edit does to a Beamer deck before anything reaches Overleaf. The output is one PDF with the current frame on the left and the proposed frame on the right, changed words in red. Once the user approves that PDF, the same review writes the proposed deck to Overleaf.

Overleaf is shared with coauthors. Only step 6 writes to it, and only after the user's approval.

## Terms

- **Baseline deck**: the deck as it stands on Overleaf, copied into the review as `base/`.
- **Proposed deck**: the clean edited deck in `proposed/`. It reads exactly as it should read on Overleaf.
- **Review copy**: the throwaway build of the proposed deck with red markup. The script makes it and adds all red and all tags.
- **Side-by-side comparison**: the PDF, one row per frame, with the baseline deck on the left and the review copy on the right.

A **review** is one folder, `temp/slide_comparison/<date>-<topic>/`, that holds all four. The script takes a review by its topic, or by its folder name when two reviews share a topic.

Everything runs through one script, written `sc` below:

```bash
python3 .claude/skills/slide-comparison/slide_comparison.py <start|build|sync|write> ...
```

## Reading the request

The request is plain words after the command. Take four things from it.

- **Write or compare.** A request that begins with `write` goes straight to step 6.
- **The review.** Topic words that match a folder in `temp/slide_comparison/` continue that review from step 2. Otherwise start a new one at step 1. With no topic words and exactly one open review, continue that one.
- **The deck.** "Main deck", or no deck named, means `slides/short_pres.tex`. Any other deck is a `.tex` file under `slides/` in the Overleaf project.
- **The part of the deck**, when the user names one. Step 3 turns it into frames.

## 1. Start the review

```bash
sc start --topic "<topic>" [--deck slides/<file>.tex]
```

This compiles the deck once to learn which files it reads, then copies only those files, in their folder structure, into `base/` and `proposed/`.

Done when it prints the review folder.

## 2. Edit the proposed deck

Make the edits the request and the conversation call for inside `proposed/`. A new or regenerated table or figure goes at the path the deck reads it from, for example `proposed/slides/tables/<name>.tex`. Red that the baseline deck already has, such as TODO notes, stays as it is.

For competing versions, copy `proposed/` to `proposed-<name>/` and edit each folder. Every `proposed*` folder becomes its own column in the comparison.

Done when the proposed deck holds every change asked for and reads as it should on Overleaf.

## 3. Settle which frames to show

With no part named, the comparison shows every changed frame in the deck. Skip to step 4.

With a part named, turn the user's words into selectors and check them with `sc build "<topic>" <selectors> --list`, which prints the frame table without making the PDF.

- `--part "<words>"` matches section and subsection titles. It also takes the appendix frames reached from that part through the deck's links, followed all the way down.
- `--title "<words>"` matches frame titles.
- `--pages 37-41,70` takes PDF pages of the current deck. The frame table lists each frame's PDF page next to its Beamer frame number. When the user's slide numbers match what the footers print and not the PDF pages, translate them to PDF pages.

Selectors add up, and matching ignores case. Ask before building only when the words fit two clearly different parts of the deck.

If the request names a part and does not say whether to show only its changed frames or every frame of it, ask that one question. Every frame is `--all-frames`.

Done when the `selected` column of the frame table marks the frames the user meant.

## 4. Build the comparison

```bash
sc build "<topic>" [selectors] [--all-frames]
```

The first build of a review compiles the full decks, about 90 seconds for the main deck, so allow a ten-minute timeout. Later builds reuse whatever has not changed. The lines it prints:

- `Shown:` the number of frames in the PDF.
- `Outside the selection:` changed frames the selection left out, counted by section and subsection.
- `Moved:` frames that changed position. A frame that only moved is left out of the PDF.
- `red could not be placed on proposed page(s) ...` names frames where red broke the build. They carry the tag only.

If it stops with `Overleaf changed since this review's working copy was made`, go to "When Overleaf changed underneath". If a deck does not compile, the message quotes the LaTeX errors. Fix the proposed deck and build again.

Done when it prints `Side by side:` and `Copy:`.

## 5. Send the comparison and wait

Send the user the PDF named on the `Copy:` line, which is `~/Downloads/sewage_slides_<topic>_side_by_side.pdf` for the main deck. Alongside it, say in one line what was shown: the part taken, and how many of its frames are appendix frames reached through links. Repeat the `Outside the selection`, `Moved` and red-placement lines when the build printed them. The PDF speaks for the changes themselves, so add no list of them.

Then wait. Further edits from the user go back to step 2 and a rebuild. The full compiled proposed deck stays in the review folder as `<name>_proposed.pdf` in case the user asks for it.

Done when the user has the PDF and has either approved it or asked for changes.

## 6. Write the approved deck to Overleaf

Run this step only after the user has approved the comparison in their own words. With several versions, they must name the one they approved.

```bash
sc write "<topic>" [--variant proposed-<name>]
```

Without `--confirm` this is a dry run. It lists each file as `new` or `replace`, counting only files that differ from Overleaf, and it lists files on Overleaf that the deck no longer reads. Act on what it prints:

- `The proposed deck changed after the last build` means the approved PDF is out of date. Rebuild, send the new comparison and wait for approval again.
- `Overleaf changed since ...` goes to "When Overleaf changed underneath", followed by a rebuild and a fresh approval.
- `Left out of the last comparison:` names changed frames the user has not seen. Show the line and ask whether to write them as well or to build a comparison that covers them first.
- Otherwise run the same command with `--confirm`.

`--confirm` first copies every file it replaces to a dated backup folder in `~/Downloads`, then copies the listed files to Overleaf. It deletes nothing there.

Then report the files written, the backup folder, and the files the deck no longer reads, which the user can remove on Overleaf themselves.

Done when it prints `Wrote N file(s)`.

## When Overleaf changed underneath

`build` and `write` first check every copied file against Overleaf. If a coauthor has changed one, they stop with exit code 3 and name the files.

1. Tell the user which files changed.
2. Run `sc sync "<topic>"`. It brings Overleaf's changes into `base/` and into every proposed folder, merging text files line by line.
3. If sync stops with exit code 4, Overleaf and the proposal changed the same lines of the files it names. Edit each named proposed file so it carries Overleaf's change together with the proposal. When the two cannot both stand, or the file is a figure, ask the user which one wins. Then run `sc sync "<topic>" --resolved <file>`, repeating `--resolved` for each file.
4. Rebuild and send the new comparison.

Done when `sync` prints `The working copy starts from Overleaf as it is now` and the rebuilt comparison is with the user.

## What the comparison shows

- Changed and added words are red on the right. Deleted words simply do not appear there.
- A frame whose text, table or figure changed keeps its black title, followed by a red `[updated]`. A frame with no counterpart in the baseline deck gets `[new]`.
- Tables and figures stay black, so a frame where only a table or figure changed shows the tag alone. The same holds for a symbol changed inside a formula and for `fragile` frames.
- A new frame faces a panel reading "Not in the current deck". A removed frame faces "Removed".
- Every panel is a page of the fully compiled deck, so each footer shows the real slide number.
- Speaker notes, commented-out LaTeX and the preamble are ignored. A change found only there does not count as a change.
- Frames are paired by label, or by title when they have none. An unlabelled frame whose title and body both changed heavily shows as one removed frame and one new frame.

## Inside a review folder

- `review.json` records each copied file as it was on Overleaf.
- `base/` is the baseline deck and `proposed*/` the proposed decks. Edit only the proposed folders.
- `build/` holds throwaway builds, including the review copy. The script rebuilds it at will.
- `frames.tsv` lists every frame with its pages, its status and whether the last selection took it.
- The two PDFs are the side-by-side comparison and the full proposed deck.

The folder is gitignored. Leave it in place after a write, as later rounds on the same topic continue from it.
