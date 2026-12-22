"""Bounded training and prediction worker. Run only inside Dockerfile.ml."""
import json, os, resource, time, traceback
from pathlib import Path
import joblib
import numpy as np
import pandas as pd

src, out = Path(os.getenv("ML_INPUT_DIR", "/input")), Path(os.getenv("ML_OUTPUT_DIR", "/output"))
out.mkdir(parents=True, exist_ok=True)
started = time.monotonic()
try:
    cfg = json.loads((src / "config.json").read_text())
    frame = pd.read_csv(src / "data.csv", dtype={"source_record_id": str})
    features = cfg.get("features", [])
    target = cfg.get("target", "")
    torch = device = None
    if cfg.get("runtime") == "cuda":
        import torch as torch_module
        if not torch_module.cuda.is_available():
            raise RuntimeError("CUDA was selected, but no CUDA GPU is available to this worker. Check host drivers, NVIDIA Container Toolkit, image and device.")
        torch, device = torch_module, torch_module.device("cuda")
    if cfg.get("action") == "predict":
        model_path = src / "model.joblib"
        estimator = joblib.load(model_path)
        subset = frame[frame.split == "test"]
        if cfg.get("record_id"):
            subset = subset[subset.source_record_id == cfg["record_id"]]
        x = subset[features].apply(pd.to_numeric, errors="coerce")
        if not hasattr(estimator, "named_steps") or "simpleimputer" not in estimator.named_steps:
            valid = x.notna().all(axis=1)
            subset, x = subset.loc[valid], x.loc[valid]
        if x.empty:
            raise ValueError("No matching test rows available for prediction")
        prediction = estimator.predict(x)
        encoder_path = src / "target-encoder.joblib"
        if encoder_path.is_file():
            prediction = joblib.load(encoder_path).inverse_transform(prediction.astype(int))
        probability = estimator.predict_proba(x).max(axis=1) if hasattr(estimator, "predict_proba") else [""] * len(x)
        result = pd.DataFrame({"source_record_id": subset.source_record_id, "actual": subset[target] if target else "", "prediction": prediction, "probability": probability})
        result.to_csv(out / "predictions.csv", index=False)
        charts, metrics = {}, {}
    else:
        if cfg.get("code"):
            scope = {"df": frame.copy(), "config": cfg, "output_dir": out, "workspace_dir": src / "workspace", "pd": pd, "np": np}
            if torch is not None:
                scope.update(torch=torch, device=device)
            spark = None
            if cfg.get("runtime") == "spark":
                from pyspark.sql import SparkSession
                os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
                spark = (SparkSession.builder.master("local[2]").appName("thesis-ml-cell")
                         .config("spark.ui.enabled", "false").config("spark.driver.host", "127.0.0.1")
                         .getOrCreate())
                scope.update(spark=spark, sdf=spark.createDataFrame(frame))
            try:
                exec(compile(cfg["code"], "<playground-cell>", "exec"), {"__builtins__": __builtins__}, scope)
            finally:
                if spark is not None:
                    spark.stop()
            custom_result = out / "result.json"
            if custom_result.is_file():
                payload = json.loads(custom_result.read_text())
                if not isinstance(payload, dict):
                    raise ValueError("Custom result.json must contain a JSON object")
                metrics, charts = payload.get("metrics", {}), payload.get("charts", {})
                if not isinstance(metrics, dict) or not isinstance(charts, dict):
                    raise ValueError("Custom result.json metrics and charts must be JSON objects")
            else:
                # Printing, saving files, or inspecting df is a valid notebook run.
                # The outer result.json is written below with empty metrics/charts.
                metrics, charts = {}, {}
        else:
            from sklearn.impute import SimpleImputer
            from sklearn.pipeline import make_pipeline
            from sklearn.preprocessing import StandardScaler, LabelEncoder
            algorithm = cfg["algorithm"]
            params = cfg.get("params", {})
            if algorithm in {"kmeans", "isolation"}:
                if algorithm == "kmeans":
                    from sklearn.cluster import KMeans
                    estimator = KMeans(n_clusters=params["n_clusters"], max_iter=params["max_iter"], n_init=params["n_init"], random_state=cfg["seed"])
                else:
                    from sklearn.ensemble import IsolationForest
                    estimator = IsolationForest(contamination=params["contamination"], n_estimators=params["n_estimators"], random_state=cfg["seed"], n_jobs=2)
            elif algorithm == "forest":
                from sklearn.ensemble import RandomForestClassifier, RandomForestRegressor
                cls = RandomForestRegressor if params["task"] == "regression" else RandomForestClassifier
                estimator = cls(n_estimators=params["n_estimators"], max_depth=params["max_depth"] or None,
                                min_samples_split=params["min_samples_split"],
                                max_features=None if params["max_features"] == "all" else params["max_features"],
                                random_state=cfg["seed"], n_jobs=2)
            elif algorithm == "xgboost":
                from xgboost import XGBClassifier, XGBRegressor
                estimator = (XGBRegressor if params["task"] == "regression" else XGBClassifier)(
                    n_estimators=params["n_estimators"], max_depth=params["max_depth"],
                    learning_rate=params["learning_rate"], subsample=params["subsample"],
                    random_state=cfg["seed"], n_jobs=2)
            elif algorithm == "svm":
                from sklearn.svm import SVC, SVR
                kwargs = {"C": params["C"], "kernel": params["kernel"]}
                estimator = SVR(**kwargs) if params["task"] == "regression" else SVC(**kwargs, probability=True, random_state=cfg["seed"])
            elif algorithm == "linear":
                from sklearn.linear_model import LinearRegression, LogisticRegression
                intercept = params["fit_intercept"] == "true"
                estimator = (LinearRegression(fit_intercept=intercept) if params["task"] == "regression"
                             else LogisticRegression(max_iter=params["max_iter"], C=params["C"], fit_intercept=intercept, random_state=cfg["seed"]))
            else:
                from sklearn.linear_model import LogisticRegression
                estimator = LogisticRegression(max_iter=params["max_iter"], C=params["C"], random_state=cfg["seed"])
            estimator = make_pipeline(SimpleImputer(strategy="median", keep_empty_features=True), StandardScaler(), estimator)
            train, test = frame[frame.split == "train"], frame[frame.split == "test"]
            if train.empty or test.empty: raise ValueError("Gold data needs train and test splits")
            if target:
                if target not in frame.columns:
                    raise ValueError(f"Selected target column {target!r} is missing from the Gold data")
                task = params.get("task", "classification")
                if task == "regression":
                    train = train.copy(); test = test.copy()
                    train[target] = pd.to_numeric(train[target], errors="coerce")
                    test[target] = pd.to_numeric(test[target], errors="coerce")
                train = train[train[target].notna()]
                if train.empty:
                    raise ValueError("No labeled training rows remain after removing missing target values")
            x, xt = train[features].apply(pd.to_numeric, errors="coerce"), test[features].apply(pd.to_numeric, errors="coerce")
            y = train[target] if target else None
            if x.isna().all().all():
                raise ValueError("No numeric training values in the selected features")
            if algorithm == "kmeans" and params["n_clusters"] > len(train):
                raise ValueError("Clusters cannot exceed the number of training rows")
            if y is not None and task == "classification":
                encoder = LabelEncoder()
                y = encoder.fit_transform(y)
                if len(encoder.classes_) < 2:
                    raise ValueError("Classification requires at least two training classes")
                joblib.dump(encoder, out / "target-encoder.joblib")
            estimator.fit(x, y) if y is not None else estimator.fit(x)
            pred = estimator.predict(xt)
            charts, metrics = {}, {}
            if y is not None:
                labeled = test[target].notna().to_numpy()
                metric_pred = np.asarray(pred)[labeled]
                yt = test.loc[test[target].notna(), target]
                if task == "classification":
                    metric_pred = encoder.inverse_transform(metric_pred.astype(int))
                yt = yt.to_numpy()
                if len(yt):
                    from sklearn.metrics import accuracy_score, f1_score, confusion_matrix, mean_absolute_error, mean_squared_error, r2_score
                    if params.get("task") == "regression":
                        metrics = {"mae": float(mean_absolute_error(yt, metric_pred)), "rmse": float(np.sqrt(mean_squared_error(yt, metric_pred)))}
                        if len(yt) > 1:
                            metrics["r2"] = float(r2_score(yt, metric_pred))
                        charts["residuals"] = {"predicted": np.asarray(metric_pred).tolist(), "residual": (np.asarray(yt)-np.asarray(metric_pred)).tolist()}
                    else:
                        metrics = {"accuracy": float(accuracy_score(yt, metric_pred)), "f1_macro": float(f1_score(yt, metric_pred, average="macro", zero_division=0))}
                        labels = sorted(np.unique(np.r_[yt, metric_pred]).tolist()); charts["labels"] = [str(x) for x in labels]
                        charts["confusion_matrix"] = confusion_matrix(yt, metric_pred, labels=labels).tolist()
                if hasattr(estimator[-1], "feature_importances_"): charts["importance"] = dict(zip(features, estimator[-1].feature_importances_.tolist()))
            elif algorithm == "kmeans":
                metrics = {"clusters_found": int(np.unique(estimator[-1].labels_).size),
                           "test_mean_squared_distance": float(-estimator.score(xt) / len(xt))}
            elif algorithm == "isolation":
                metrics = {"test_outliers": int((pred == -1).sum()), "test_outlier_rate": float((pred == -1).mean())}
            joblib.dump(estimator, out / "model.joblib")
    (out / "result.json").write_text(json.dumps({"metrics": metrics, "charts": charts, "resources": {"peak_memory_mb": resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, "duration_s": time.monotonic()-started}}, allow_nan=False))
except Exception as exc:
    (out / "error.txt").write_text(f"{type(exc).__name__}: {exc}\n{traceback.format_exc()}")
    raise
