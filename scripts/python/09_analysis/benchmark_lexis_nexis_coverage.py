#!/usr/bin/env python3
"""LexisNexis Sewage-Pollution Coverage Classifier Benchmark

Purpose: Compare TF–IDF, text embeddings and RoBERTa with the majority vote
         from three LLM runs. The supervised methods use five test folds that
         keep near-duplicate articles together. Score the full reference sample
         and the subset labelled in the review workbook or a follow-up check.
         Runs strictly offline (HF_HUB_OFFLINE=1) against pinned local model
         revisions.

Author: Jacopo Olivieri
Date: 2026-10-18

Usage:
  python3 scripts/python/09_analysis/benchmark_lexis_nexis_coverage.py \\
      {tfidf|embeddings|roberta|score} --data-dir DATA --run-dir RUN

Inputs:
  - DATA/hand_labels_v3.parquet (article text, reference labels and label sources)
  - DATA/article_coverage_labels.parquet (full-corpus LLM majority votes)

Outputs:
  - RUN/tfidf.parquet, RUN/embeddings.parquet and RUN/roberta.parquet
    (held-out predictions keyed by article, duplicate group and fold)
  - RUN/classifier_benchmark.csv (precision, recall, false positives and false negatives)
"""

import argparse
import os
import re
import tempfile
from pathlib import Path

import numpy as np
import pandas as pd
from sklearn.feature_extraction.text import TfidfVectorizer
from sklearn.linear_model import LogisticRegression
from sklearn.metrics.pairwise import cosine_similarity
from sklearn.model_selection import StratifiedGroupKFold

METHODS = ("tfidf", "embeddings", "roberta")
LABEL = "sewage_pollution_coverage"
KEY = ["article_id", "group", "fold"]

# Tested with pandas 3.0.6, numpy 2.5.4, pyarrow 26.0.0 and scikit-learn 1.8.0.
#   TF-IDF and scoring: Python 3.14.8
#   Embeddings: Python 3.12.15, transformers 4.57.1, sentence-transformers 5.1.2,
#     torch 2.14.1, einops 0.8.2
#   RoBERTa: Python 3.14.8, transformers 5.20.2, torch 2.14.1, accelerate 1.15.0,
#     datasets 5.1.0
# Cached model revisions used in the same run.
ROBERTA_REVISION = "e2da8e2f811d1448a5b465c236feacd80ffbac7b"
NOMIC_REVISION = "e9b6763023c676ca8431644204f50c2b100d9aab"
NOMIC_CODE_REVISION = "7710840340a098cfb869c4f65e87cf2b1b70caca"


def reference_sample(data_dir):
    """Load and validate uniquely keyed, fully labelled reference articles."""
    path = data_dir / "hand_labels_v3.parquet"
    sample = pd.read_parquet(path, columns=["article_id", "body", LABEL, "label_source"])
    if (sample.empty or sample.isna().any().any() or
            sample.article_id.duplicated().any() or not sample[LABEL].isin([0, 1]).all() or
            not sample.label_source.isin(["review_v2", "v3_check", "v2_runs_agreed"]).all()):
        raise ValueError("Expected uniquely keyed and fully labelled reference articles")
    return sample.reset_index(drop=True)


def grouped_folds(sample):
    """Cluster exact and char 3-5-gram near-duplicate articles (cosine >= 0.97)
    via union-find before assigning 5-fold StratifiedGroupKFold splits so
    syndicated or lightly edited articles cannot leak across train and test folds.
    """
    # Fold assignment depends on each group's root index, so row order and
    # union direction must not change.
    norm = sample.body.map(lambda body: re.sub(r"\s+", " ", body.strip().lower()))
    parents = list(range(len(sample)))

    def root(index):
        while parents[index] != index:
            parents[index] = parents[parents[index]]
            index = parents[index]
        return index

    for indices in norm.groupby(norm).groups.values():
        for index in indices[1:]:
            parents[root(index)] = root(indices[0])
    vectors = TfidfVectorizer(analyzer="char_wb", ngram_range=(3, 5)).fit_transform(norm)
    similarity = cosine_similarity(vectors)
    np.fill_diagonal(similarity, 0)
    # Group syndicated or lightly edited near-duplicates into one CV fold to prevent leakage.
    for left, right in zip(*np.where(similarity >= 0.97)):
        parents[root(left)] = root(right)
    sample["group"] = [root(index) for index in range(len(sample))]
    splitter = StratifiedGroupKFold(n_splits=5, shuffle=True, random_state=42)
    folds = list(splitter.split(sample.body, sample[LABEL], sample.group))
    sample["fold"] = -1
    for fold, (_, test) in enumerate(folds):
        sample.loc[test, "fold"] = fold
    return folds


def logistic_predictions(sample, folds, method):
    """Generate out-of-fold class-balanced logistic regression predictions.

    TF-IDF refits its vocabulary and IDF weights inside each outer training fold
    to avoid leakage; embeddings encode the corpus once with frozen
    nomic-embed-text-v1.5 (8,192-token context via rotary_scaling_factor=2).
    """
    if method == "embeddings":
        from sentence_transformers import SentenceTransformer

        model = SentenceTransformer(
            "nomic-ai/nomic-embed-text-v1.5", revision=NOMIC_REVISION, trust_remote_code=True,
            config_kwargs={"code_revision": NOMIC_CODE_REVISION},
            model_kwargs={"code_revision": NOMIC_CODE_REVISION, "rotary_scaling_factor": 2},
        )
        model.max_seq_length = 8192
        # nomic-embed-text-v1.5 expects the "classification: " task prefix for classification embeddings.
        features = model.encode(("classification: " + sample.body).tolist(), batch_size=4,
                                show_progress_bar=False)
    predictions = np.empty(len(sample), dtype=int)
    for train, test in folds:
        if method == "tfidf":
            # Learn the vocabulary and IDF weights from the outer training fold.
            vectorizer = TfidfVectorizer(ngram_range=(1, 2), sublinear_tf=True, min_df=3,
                                         max_df=0.9, stop_words="english", max_features=50000)
            x_train = vectorizer.fit_transform(sample.body.iloc[train])
            x_test = vectorizer.transform(sample.body.iloc[test])
        else:
            x_train, x_test = features[train], features[test]
        clf = LogisticRegression(max_iter=2000, class_weight="balanced", C=1.0)
        predictions[test] = clf.fit(x_train, sample[LABEL].iloc[train]).predict(x_test)
    return predictions


def roberta_predictions(sample, folds, run_dir):
    """Fine-tune roberta-base per outer fold (512-token truncation, inverse-frequency
    class-weighted cross-entropy via WeightedTrainer, 8 epochs) and predict with
    the checkpoint achieving the highest inner-validation F1.
    """
    import torch
    from datasets import Dataset
    from sklearn.metrics import f1_score
    from sklearn.model_selection import train_test_split
    from sklearn.utils.class_weight import compute_class_weight
    from transformers import (AutoModelForSequenceClassification, AutoTokenizer,
                              DataCollatorWithPadding, Trainer, TrainingArguments, set_seed)

    tokenizer = AutoTokenizer.from_pretrained("roberta-base", revision=ROBERTA_REVISION)

    def dataset(rows):
        frame = pd.DataFrame({"text": rows.body.values, "labels": rows[LABEL].values})
        return Dataset.from_pandas(frame).map(
            lambda batch: tokenizer(batch["text"], truncation=True, max_length=512), batched=True
        )

    class WeightedTrainer(Trainer):
        def compute_loss(self, model, inputs, return_outputs=False, num_items_in_batch=None):
            labels = inputs.pop("labels")
            outputs = model(**inputs)
            loss = torch.nn.functional.cross_entropy(outputs.logits, labels,
                                                      weight=self.class_weights.to(outputs.logits.device))
            return (loss, outputs) if return_outputs else loss

    def metrics(result):
        return {"f1": f1_score(result.label_ids, result.predictions.argmax(-1), zero_division=0)}

    predictions = np.empty(len(sample), dtype=int)
    for train, test in folds:
        set_seed(42)
        # Inner validation split is stratified by label at the article level (rather
        # than grouped) to reproduce the original benchmark's checkpoint selection.
        fit, valid = train_test_split(sample.iloc[train], test_size=0.15,
                                      stratify=sample[LABEL].iloc[train], random_state=42)
        weights = compute_class_weight("balanced", classes=np.array([0, 1]), y=fit[LABEL].values)
        model = AutoModelForSequenceClassification.from_pretrained(
            "roberta-base", revision=ROBERTA_REVISION, num_labels=2
        )
        with tempfile.TemporaryDirectory(dir=run_dir) as checkpoints:
            args = TrainingArguments(
                output_dir=checkpoints, eval_strategy="epoch", save_strategy="epoch",
                learning_rate=2e-5, per_device_train_batch_size=8, per_device_eval_batch_size=8,
                gradient_accumulation_steps=2, num_train_epochs=8, weight_decay=0.01,
                load_best_model_at_end=True, metric_for_best_model="f1", save_total_limit=1,
                logging_steps=5, report_to="none", seed=42)
            trainer = WeightedTrainer(model=model, args=args, train_dataset=dataset(fit),
                                      eval_dataset=dataset(valid), data_collator=DataCollatorWithPadding(tokenizer),
                                      compute_metrics=metrics)
            trainer.class_weights = torch.tensor(weights, dtype=torch.float32)
            trainer.train()
            predictions[test] = trainer.predict(dataset(sample.iloc[test])).predictions.argmax(-1)
    return predictions


def score(sample, data_dir, run_dir):
    """Merge held-out supervised predictions with full-corpus LLM votes and write
    precision/recall summaries for both the full reference sample (`all`) and
    the human-adjudicated/checked subset (`reviewed`, excluding `v2_runs_agreed`
    to guard against circularity with earlier LLM agreement).
    """
    votes = pd.read_parquet(data_dir / "article_coverage_labels.parquet", columns=["article_id", LABEL])
    sample = sample.merge(votes.rename(columns={LABEL: "llm"}), on="article_id", how="left",
                          validate="one_to_one")
    for method in METHODS:
        held_out = pd.read_parquet(run_dir / f"{method}.parquet")
        if len(held_out) != len(sample):
            raise ValueError(f"{method}: expected one held-out prediction per reference article")
        sample = sample.merge(held_out[KEY + [method]], on=KEY, how="left", validate="one_to_one")
    rows = []
    for method in (*METHODS, "llm"):
        if not sample[method].isin([0, 1]).all():
            raise ValueError(f"{method}: missing, incompatible or invalid predictions")
        for subset, data in [("all", sample), ("reviewed", sample[sample.label_source != "v2_runs_agreed"])]:
            actual, predicted = data[LABEL], data[method]
            tp = int(((actual == 1) & (predicted == 1)).sum())
            fp = int(((actual == 0) & (predicted == 1)).sum())
            fn = int(((actual == 1) & (predicted == 0)).sum())
            rows.append(dict(method=method, subset=subset, articles=len(data), positives=int(actual.sum()),
                             precision=tp / (tp + fp) if tp + fp else np.nan,
                             recall=tp / (tp + fn) if tp + fn else np.nan,
                             false_positives=fp, false_negatives=fn))
    result = pd.DataFrame(rows)
    result.to_csv(run_dir / "classifier_benchmark.csv", index=False)
    print(result.to_string(index=False))


def main():
    """CLI entry point for fitting one benchmark method or scoring saved predictions."""
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("method", choices=(*METHODS, "score"))
    parser.add_argument("--data-dir", type=Path, required=True)
    parser.add_argument("--run-dir", type=Path, required=True)
    args = parser.parse_args()
    # Enforce offline loading of pinned HuggingFace revisions and isolate Nomic dynamic modules inside run_dir.
    os.environ["HF_HUB_OFFLINE"] = "1"
    os.environ.setdefault("HF_MODULES_CACHE", str(args.run_dir.resolve() / "model_code"))
    sample = reference_sample(args.data_dir)
    folds = grouped_folds(sample)
    if args.method == "score":
        score(sample, args.data_dir, args.run_dir)
        return
    args.run_dir.mkdir(parents=True, exist_ok=True)
    destination = args.run_dir / f"{args.method}.parquet"
    if destination.exists():
        raise FileExistsError(f"Predictions already exist: {destination}. Choose a fresh run directory.")
    if args.method == "roberta":
        predictions = roberta_predictions(sample, folds, args.run_dir)
    else:
        predictions = logistic_predictions(sample, folds, args.method)
    sample[KEY].assign(**{args.method: predictions}).to_parquet(destination, index=False)


if __name__ == "__main__":
    main()
