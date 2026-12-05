"""Importable spaCy named-entity helper for Spark Python workers.

Kept separate from the driver entrypoint so Python workers do not attempt to
unpickle function references from `__main__` (pyspark.daemon).
"""
from __future__ import annotations
from functools import lru_cache

ENT_TYPES = {"PERSON", "ORG", "GPE", "LOC", "FAC", "PRODUCT", "EVENT", "NORP", "WORK_OF_ART"}

@lru_cache(maxsize=2)
def _load_spacy(model: str):
    import spacy
    return spacy.load(model, disable=["parser", "tagger", "attribute_ruler", "lemmatizer"])

def named_entities(text: str | None, model: str = "en_core_web_sm") -> list[dict]:
    if not text:
        return []
    nlp = _load_spacy(model)
    output = []
    for ent in nlp(text[:10000]).ents:
        name = " ".join(ent.text.split()).strip()
        if ent.label_ in ENT_TYPES and len(name) >= 2:
            output.append({"entity": name, "entity_type": ent.label_})
    return output
