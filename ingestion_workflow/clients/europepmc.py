"""Searching Europe PMC's REST API, paged by cursor to the end; no key."""

from __future__ import annotations

import logging
from typing import Dict, List

import requests

from ingestion_workflow.models import Identifiers
from ingestion_workflow.models.ids import Identifier
from ingestion_workflow.utils.http import Pacer, retry_transient

logger = logging.getLogger(__name__)

EUROPEPMC_SEARCH_URL = "https://www.ebi.ac.uk/europepmc/webservices/rest/search"
#: The most results Europe PMC returns in one page.
EUROPEPMC_SEARCH_PAGE_SIZE = 1000
#: Europe PMC asks for reasonable use and publishes no rate limit.
_MIN_REQUEST_INTERVAL = 0.1


def _identifier_from(record: Dict) -> Identifier:
    """The record's PMID, PMCID and DOI; a preprint server's DOI is filed as the preprint's.

    A record with none of them keeps its Europe PMC source and id, so the caller
    can count what the catalog cannot hold.
    """
    identifier = Identifier(
        pmid=record.get("pmid"), pmcid=record.get("pmcid"), doi=record.get("doi")
    )
    if not (identifier.pmid or identifier.pmcid or identifier.asking_doi):
        identifier["europepmc"] = f"{record.get('source')}:{record.get('id')}"
    return identifier


class EuropePmcClient:
    """Europe PMC's /search, `resultType=lite`."""

    def __init__(self) -> None:
        self._session = requests.Session()
        self._pace = Pacer()

    def count(self, query: str) -> int:
        """How many records match `query`."""
        payload = self._request({"query": query, "pageSize": "1", "cursorMark": "*"})
        return int(payload["hitCount"])

    def search(self, query: str) -> Identifiers:
        """Every record matching `query`, by cursor until the cursor stops changing or a
        page is empty.

        A record whose ids cannot be read is logged and skipped whole, as the
        other providers' searches do.
        """
        params = {"query": query, "pageSize": str(EUROPEPMC_SEARCH_PAGE_SIZE), "cursorMark": "*"}
        found: List[Identifier] = []
        while True:
            payload = self._request(params)
            records = (payload.get("resultList") or {}).get("result") or []
            for record in records:
                try:
                    found.append(_identifier_from(record))
                except ValueError as exc:
                    logger.warning(
                        "Europe PMC record %s:%s: %s; its ids not used",
                        record.get("source"), record.get("id"), exc,
                    )
            following = payload.get("nextCursorMark")
            if not records or not following or following == params["cursorMark"]:
                return Identifiers(found)
            params = {**params, "cursorMark": following}

    @retry_transient(5, 30)
    def _request(self, params: Dict[str, str]) -> Dict:
        self._pace.wait(_MIN_REQUEST_INTERVAL)
        response = self._session.get(
            EUROPEPMC_SEARCH_URL,
            params={**params, "resultType": "lite", "format": "json"},
            timeout=60,
        )
        response.raise_for_status()
        return response.json()
