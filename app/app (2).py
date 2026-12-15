"""Web page: classify Arabic news with the serial and the Spark model."""
import json
import sys
import time
from pathlib import Path

import joblib
import streamlit as st

ROOT = Path(__file__).resolve().parents[1]  # repo folder (/app on the cluster)
sys.path.insert(0, str(ROOT))  # so that "src..." can be imported
from src.common.normalize import normalize

SPARK_NORMALIZE = True  # must match how the Spark model was trained


@st.cache_resource
def load_serial():
    folder = ROOT / "models" / "serial"
    return (joblib.load(folder / "vectorizer.joblib"),
            joblib.load(folder / "model.joblib"))


@st.cache_resource
def load_spark():
    from pyspark.ml import PipelineModel
    from pyspark.sql import SparkSession

    folder = ROOT / "models" / "spark"
    labels = json.loads((folder / "labels.json").read_text(encoding="utf-8"))
    if isinstance(labels, dict):  # {"0": "Finance", ...} -> list by number
        labels = [labels[str(i)] for i in range(len(labels))]
    spark = (SparkSession.builder.appName("news-web-app")
             .master("spark://node0:7077")
             .config("spark.executor.memory", "512m")
             .config("spark.cores.max", "2")
             .getOrCreate())
    return spark, PipelineModel.load(str(folder / "linear_svc")), labels


def predict_serial(loaded, texts):
    vectorizer, model = loaded
    # the vectorizer normalizes the text itself
    return [str(label) for label in model.predict(vectorizer.transform(texts))]


def predict_spark(loaded, texts):
    spark, model, labels = loaded
    if SPARK_NORMALIZE:
        texts = [normalize(t) for t in texts]
    data = spark.createDataFrame([(t,) for t in texts], ["text"])
    rows = model.transform(data).select("prediction").collect()
    return [labels[int(row["prediction"])] for row in rows]


def compare(texts):
    """Run both models on the same texts and show them side by side."""
    models = [("Serial", load_serial, predict_serial),
              ("Distributed (Spark)", load_spark, predict_spark)]
    for column, (name, load, predict) in zip(st.columns(2), models):
        with column:
            st.subheader(name)
            try:
                with st.spinner("Working..."):
                    loaded = load()  # loading is not part of the time
                    start = time.perf_counter()
                    labels = predict(loaded, texts)
                    seconds = time.perf_counter() - start
            except Exception as error:  # one model failing keeps the other
                st.error(f"{name} is not available: {error}")
                continue
            if len(texts) == 1:
                st.metric("Category", labels[0])
            else:
                st.metric("Texts classified", len(labels))
                st.dataframe({"text": [t[:60] for t in texts], "category": labels})
            st.write(f"Time: {seconds:.4f} seconds")


st.set_page_config(page_title="Arabic News Classifier")
# Arabic is written right to left
st.markdown("<style>textarea {direction: rtl; text-align: right;}</style>",
            unsafe_allow_html=True)
st.title("Arabic News Classifier")

one_tab, file_tab = st.tabs(["One text", "File of texts"])

with one_tab:
    text = st.text_area("Arabic news text", height=200)
    if st.button("Classify text"):
        if text.strip():
            compare([text.strip()])
        else:
            st.error("Write a text first.")

with file_tab:
    uploaded = st.file_uploader("UTF-8 .txt file, one article per line", type="txt")
    if st.button("Classify file"):
        if uploaded is None:
            st.error("Upload a file first.")
        else:
            content = uploaded.getvalue().decode("utf-8-sig", errors="replace")
            lines = [line.strip() for line in content.splitlines() if line.strip()]
            if lines:
                compare(lines)
            else:
                st.error("The file is empty.")
