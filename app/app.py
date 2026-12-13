"""Web page: classify Arabic news with the serial and the distributed model.

This first version returns FAKE results. Only predict_serial() and
predict_spark() need to change when the real models are ready.
"""
import time

import streamlit as st


def predict_serial(texts):
    """TODO: load Farah's model from models/serial/ and predict."""
    return ["Sports"] * len(texts)  # fake result


def predict_spark(texts):
    """TODO: PipelineModel.load(...) + labels.json from models/spark/."""
    return ["Sports"] * len(texts)  # fake result


def timed(predict, texts):
    start = time.perf_counter()
    labels = predict(texts)
    return labels, time.perf_counter() - start


def compare(texts):
    """Run both models on the same texts and show them side by side."""
    results = [("Serial", predict_serial), ("Distributed (Spark)", predict_spark)]
    for column, (name, predict) in zip(st.columns(2), results):
        labels, seconds = timed(predict, texts)
        with column:
            st.subheader(name)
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
st.warning("Demo version: the results are fake until the models are connected.")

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
