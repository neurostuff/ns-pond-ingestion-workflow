"""Whether a paper studies animals rather than people, from its metadata.

PubMed's MeSH headings say it when the paper is indexed: "Animals" without "Humans". A paper
not yet indexed (or not in PubMed) is read from its title: an animal word (a species or a lab
strain) with no word for human participants. On the papers analyses had passed (2026-12-09),
MeSH marked 3,453 and the title 337. Abstracts are not read: a rule on them marked 135 more,
reviews of animal work among them.
"""

from __future__ import annotations

import re
from typing import Any, Mapping, Optional

ANIMAL = re.compile(
    r"\b(rats?|mice|murine|rodents?|monkeys?|macaques?|marmosets?|non-?human primates?|nhps?|"
    r"pigs?|piglets?|swine|porcine|dogs?|canine|cats?|feline|sheep|ovine|ferrets?|rabbits?|"
    r"zebrafish|songbirds?|zebra finch(?:es)?|pigeons?|voles?|gerbils?|hamsters?|chimpanzees?|"
    r"baboons?|rhesus|sprague[- ]dawley|wistar|long[- ]evans|c57bl)\b|\bmouse brain\b", re.I)
#: Words only people are: not "adult" or "subjects", which titles of animal work use too.
HUMAN = re.compile(
    r"\b(humans?|participants?|patients?|volunteers?|children|adolescents?|infants?|men|women|"
    r"people|persons?|twins|healthy controls?)\b", re.I)


def _mesh(payload: Mapping[str, Any]) -> set:
    citation = (((payload.get("raw_metadata") or {}).get("pubmed") or {})
                .get("MedlineCitation") or {})
    headings = (citation.get("MeshHeadingList") or {}).get("MeshHeading") or []
    if isinstance(headings, dict):
        headings = [headings]
    return {str((h.get("DescriptorName") or {}).get("#text") or "")
            for h in headings if isinstance(h, dict)}


def non_human(payload: Optional[Mapping[str, Any]]) -> Optional[str]:
    """Why the paper of this metadata payload studies animals, or None: a human study, or one
    the metadata cannot tell."""
    if not payload:
        return None
    mesh = _mesh(payload)
    if mesh:
        if "Animals" in mesh and "Humans" not in mesh:
            return "MeSH: Animals, not Humans"
        return None
    title = str(payload.get("title") or "")
    found = ANIMAL.search(title)
    if found and not HUMAN.search(title):
        return f"title names {found.group(0)!r} and no human participants"
    return None
