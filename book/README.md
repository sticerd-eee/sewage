# Releasing the book

The [public site](https://sticerd-eee.github.io/sewage/) is served from the root of `gh-pages`. The GitHub workflow has read-only access. It checks the configured chapters, section references, figure labels, archived hedonic chapter, and standalone report inputs. These checks cannot verify the results of private computations.

## Prepare a full release

1. Start from the approved revision in an isolated checkout with R 4.6.0, `rv`, Quarto, and Python. Run `rv sync` from the project root. Use an isolated library and authorised local copies of the inputs and outputs. The event study reads saved sales and rental estimates under `output/regs/`. Include the difference-in-differences results, Sun–Abraham model directories, and their indexes. The estimation chunks are disabled. Keep `output/log/` writable.
2. Check the sales and rental inputs, including the two signed-pair CSVs used by `scaled_effects.qmd`. Restore the reviewed images and interactive maps in `book/book_figs/` from the published site. The optional map generation chunks require `tmap` and are disabled during a normal render.
3. Start with a fresh build directory and run `quarto render book` from the project root. The post-render step assembles the four interactive reports from saved public grids. Check the local preview for unresolved references, missing figures, and broken maps.
4. Review the rendered pages, widget payloads, figures, and search index for private records, local paths, and unintended downloads. Keep the source tree, caches, data, and model files out of the release.

## Publish after review

Use a separate, up-to-date checkout of `gh-pages`. Copy only approved regular files from `book/_site/`. Never copy the source directory or follow its symlinks. Preserve `.nojekyll`, the reports, the historical house and rental exploration pages, and the assets those pages use, including versioned files under `site_libs/`. Keep any newer report releases intact.

Preview the combined site. Check navigation, search results, maps, all four reports, and the three historical chapters. Review the staged diff for deletions, symlinks, Git LFS pointers, and files outside the approved release. After explicit publication approval, commit the reviewed files and use a normal fast-forward push to `gh-pages`. If the branch advanced, review the combined site again.

## Publish only the interactive reports

With publication approval, run `bash book/publish_reports.sh` from a clean checkout of `main` after merging. It rebuilds and pushes the reports directly. Review the saved results and report templates before running it.
