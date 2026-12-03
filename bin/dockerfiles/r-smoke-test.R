# Build-time check for the computing-unit-master image (WITH_R_SUPPORT=true).
#
# install.packages()/BiocManager::install() only warn when a package fails, and a
# package can install cleanly yet crash on this R version (irlba 2.4.x on R 4.3).
# This script loads the packages the R UDF operators use and runs the calls the
# single-cell workflows make, on small built-in or mock data. Any error fails the
# docker build.

pkgs <- c("arrow", "coro", "aws.s3", "reticulate", "Seurat", "SeuratObject",
          "harmony", "scSorter", "SingleCellExperiment", "scDblFinder", "scran",
          "scater", "BiocParallel", "glmGamPoi", "irlba", "xgboost", "leidenbase",
          "uwot", "Cairo", "dplyr", "ggplot2", "bench", "RCurl", "htmltools",
          "DESeq2", "openxlsx")
missing <- pkgs[!vapply(pkgs, requireNamespace, logical(1), quietly = TRUE)]
if (length(missing)) stop("R packages failed to install: ", paste(missing, collapse = ", "))

check <- function(label, expr) {
  t0 <- Sys.time()
  tryCatch(suppressWarnings(suppressMessages(force(expr))),
           error = function(e) stop(sprintf("R smoke test '%s' failed: %s", label, conditionMessage(e)), call. = FALSE))
  cat(sprintf("R smoke test OK: %-28s (%.0fs)\n", label, as.numeric(Sys.time() - t0, units = "secs")))
}

set.seed(42)
library(Seurat)

check("irlba", irlba::irlba(matrix(rnorm(2000), 100), nv = 3))

s <- SeuratObject::pbmc_small
check("LogNormalize + RunPCA", {
  s <- NormalizeData(s, verbose = FALSE)
  s <- FindVariableFeatures(s, verbose = FALSE)
  s <- ScaleData(s, verbose = FALSE)
  s <- RunPCA(s, npcs = 10, verbose = FALSE)
})
check("RunHarmony", s <- harmony::RunHarmony(s, group.by.vars = "groups", dims.use = 1:10, verbose = FALSE))
check("RunUMAP + Leiden clustering", {
  s <- RunUMAP(s, reduction = "harmony", dims = 1:10, verbose = FALSE)
  s <- FindNeighbors(s, reduction = "harmony", dims = 1:10, verbose = FALSE)
  s <- FindClusters(s, resolution = 0.5, algorithm = 4, verbose = FALSE)
})
check("SCTransform v2 (glmGamPoi)", {
  if (!isNamespaceLoaded("glmGamPoi")) loadNamespace("glmGamPoi")
  SCTransform(SeuratObject::pbmc_small, vst.flavor = "v2", verbose = FALSE)
})
check("scDblFinder", {
  sce <- scuttle::mockSCE(ncells = 400, ngenes = 1000)
  sce$sample <- rep(c("a", "b"), length.out = ncol(sce))
  sce <- scDblFinder::scDblFinder(sce, samples = "sample", BPPARAM = BiocParallel::SerialParam())
  stopifnot("scDblFinder.class" %in% colnames(SummarizedExperiment::colData(sce)))
})
check("Cairo PNG", {
  f <- tempfile(fileext = ".png"); Cairo::CairoPNG(f); print(ggplot2::ggplot()); grDevices::dev.off()
  stopifnot(file.size(f) > 0)
})

cat("R smoke test: all checks passed\n")
