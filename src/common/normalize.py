"""Arabic normalization, shared by the serial and Spark versions."""
import re

DIACRITICS = re.compile(r"[ً-ٰٟـ]")  # harakat + tatweel


def normalize(text: str) -> str:
    text = DIACRITICS.sub("", text)
    text = re.sub("[أإآ]", "ا", text)
    return text.replace("ة", "ه").replace("ى", "ي")
