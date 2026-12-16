# Runs one analysis script with every here::here("output", ...) path redirected
# into temp/analysis_runs/<variant>, because output/ is a symlink into Dropbox.
# Usage: Rscript run_redirected.R <variant> <script path relative to repo> <main|toplevel>
args <- commandArgs(trailingOnly = TRUE)
if (length(args) < 2L) {
  stop("Usage: Rscript run_redirected.R <variant> <script> [main|toplevel]", call. = FALSE)
}
variant <- args[[1]]
script <- args[[2]]
mode <- match.arg(if (length(args) >= 3L) args[[3]] else "main", c("main", "toplevel"))
data.table::setDTthreads(1)
repo <- here::here()
out_root <- here::here("temp", "analysis_runs", variant)
dir.create(out_root, recursive = TRUE, showWarnings = FALSE)
stopifnot(!grepl("Dropbox|CloudStorage", normalizePath(out_root)))

original_here <- here::here
output_prefix <- original_here("output")
data_prefix <- original_here("data")
# data/ also resolves into Dropbox and is only read, so it is the one exemption.
redirected_here <- function(...) {
  path <- original_here(...)
  if (identical(path, output_prefix) || startsWith(path, paste0(output_prefix, "/"))) {
    path <- paste0(out_root, substring(path, nchar(output_prefix) + 1L))
  }
  resolved <- normalizePath(path, mustWork = FALSE)
  if (grepl("Dropbox|CloudStorage", resolved) &&
      !startsWith(path, paste0(data_prefix, "/")) && !identical(path, data_prefix)) {
    stop("Refusing a path that resolves into Dropbox: ", path, call. = FALSE)
  }
  path
}
utils::assignInNamespace("here", redirected_here, ns = "here")
stopifnot(startsWith(here::here("output", "tables", "x.tex"), out_root))

guard_write <- function(path) {
  if (is.character(path) && length(path) == 1L &&
      grepl("Dropbox|CloudStorage", normalizePath(path, mustWork = FALSE))) {
    stop("Refusing to write into Dropbox: ", path, call. = FALSE)
  }
}
trace("writeLines", tracer = quote(if (is.character(con)) guard_write(con)), print = FALSE)
trace("saveRDS", tracer = quote(if (is.character(file)) guard_write(file)), print = FALSE)
trace("write.csv", where = asNamespace("utils"),
      tracer = quote(if (is.character(file)) guard_write(file)), print = FALSE)
trace("fwrite", where = asNamespace("data.table"),
      tracer = quote(guard_write(file)), print = FALSE)
trace("ggsave", where = asNamespace("ggplot2"),
      tracer = quote(guard_write(filename)), print = FALSE)
trace("cairo_pdf", where = asNamespace("grDevices"),
      tracer = quote(guard_write(filename)), print = FALSE)
trace("file.rename", tracer = quote(guard_write(to)), print = FALSE)

setwd(repo)
started <- Sys.time()
cat(sprintf("[run] variant=%s script=%s\n", variant, script))
env <- new.env(parent = globalenv())
script_path <- if (startsWith(script, "/")) script else file.path(repo, script)
sys.source(script_path, envir = env, keep.source = FALSE)
if (mode == "main") invisible(env$main())
cat(sprintf("\n[run] %s finished in %.1f min\n", script,
            as.numeric(difftime(Sys.time(), started, units = "mins"))))
print(warnings())
