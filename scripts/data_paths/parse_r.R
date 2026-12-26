if (getRversion() != "4.6.0") stop("R 4.6.0 is required")

# Each request contains a line count followed by source text. No filenames or
# expressions from the request are passed to the interpreter as instructions.
input <- file("stdin", open = "r", encoding = "UTF-8")
emit <- function(x) {
  utils::write.table(x, stdout(), sep = "\t", row.names = FALSE,
                     col.names = FALSE, qmethod = "double")
}
repeat {
  count <- readLines(input, n = 1L, warn = FALSE)
  if (!length(count)) break
  lines <- readLines(input, n = as.integer(count), warn = FALSE)
  stopifnot(length(lines) == as.integer(count))
  tryCatch({
    expr <- parse(text = lines, keep.source = TRUE, encoding = "UTF-8")
    tree <- utils::getParseData(expr)
    if (length(expr) && !nrow(tree)) stop("Missing R parse tree")
    if (!is.null(tree) && nrow(tree) > 0L) {
      emit(tree[c("id", "parent", "token", "line1", "col1", "line2", "col2", "text")])
    }
  }, error = function(e) emit(data.frame(type = "error", message = conditionMessage(e))))
  cat("end\n")
}
close(input)
