
"""
Data_pipeline-failure/interoperability/client.py
Generic client layer for interacting with Source Interoperability API
and Destination Receiver API.

Provides:
- InteropSourceClient: retrieves dataset manifests and paginated records.
- DestinationClient: dispatches validated dataset batches to destination.
"""

from typing import Any, Dict, List, Optional

import httpx
from fastapi.testclient import TestClient

from interoperability.schemas import SourceManifest


class InteropSourceClient:
    """Client for querying the generic source interoperability API."""

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:8000",
        app_instance: Optional[Any] = None,
        timeout: float = 30.0,
    ):
        self.base_url = base_url.rstrip("/")
        self.app_instance = app_instance
        self.timeout = timeout
        self._test_client = (
            TestClient(app_instance) if app_instance else None
        )

    def _get(self, endpoint: str, params: Optional[Dict[str, Any]] = None):
        """Perform a GET request using HTTP or TestClient."""

        if self._test_client:
            response = self._test_client.get(endpoint, params=params)
        else:
            with httpx.Client(
                base_url=self.base_url,
                timeout=self.timeout,
            ) as client:
                response = client.get(endpoint, params=params)

        response.raise_for_status()
        return response

    def get_manifest(self, dataset_name: str) -> SourceManifest:
        """
        Retrieve the source manifest for a specific dataset.

        Expected endpoint:
        GET /datasets/{dataset_name}/manifest
        """

        if not dataset_name:
            raise ValueError("dataset_name cannot be empty")

        response = self._get(
            f"/datasets/{dataset_name}/manifest"
        )

        return SourceManifest(**response.json())

    def get_records_page(
        self,
        dataset_name: str,
        limit: int = 100,
        offset: int = 0,
    ) -> Dict[str, Any]:
        """
        Retrieve a paginated batch of records from a dataset.

        Expected endpoint:
        GET /datasets/{dataset_name}/records
        """

        if not dataset_name:
            raise ValueError("dataset_name cannot be empty")

        if limit < 1:
            raise ValueError("limit must be greater than zero")

        if offset < 0:
            raise ValueError("offset cannot be negative")

        params = {
            "limit": limit,
            "offset": offset,
        }

        response = self._get(
            f"/datasets/{dataset_name}/records",
            params=params,
        )

        return response.json()


class DestinationClient:
    """Client for dispatching validated batches to the destination API."""

    def __init__(
        self,
        base_url: str = "http://127.0.0.1:8001",
        app_instance: Optional[Any] = None,
        timeout: float = 30.0,
    ):
        self.base_url = base_url.rstrip("/")
        self.app_instance = app_instance
        self.timeout = timeout
        self._test_client = (
            TestClient(app_instance) if app_instance else None
        )

    def send_batch(
        self,
        run_id: str,
        dataset_name: str,
        source_system: str,
        records: List[Dict[str, Any]],
    ) -> Dict[str, Any]:
        """
        Send a validated batch to the generic destination receiver.

        Required payload:
        - run_id
        - dataset_name
        - source_system
        - records
        """

        if not run_id:
            raise ValueError("run_id cannot be empty")

        if not dataset_name:
            raise ValueError("dataset_name cannot be empty")

        if not source_system:
            raise ValueError("source_system cannot be empty")

        if not isinstance(records, list):
            raise TypeError("records must be a list")

        payload = {
            "run_id": run_id,
            "dataset_name": dataset_name,
            "source_system": source_system,
            "records": records,
        }

        if self._test_client:
            response = self._test_client.post(
                "/destination/v1/receive-batch",
                json=payload,
            )
        else:
            with httpx.Client(
                base_url=self.base_url,
                timeout=self.timeout,
            ) as client:
                response = client.post(
                    "/destination/v1/receive-batch",
                    json=payload,
                )

        response.raise_for_status()
        return response.json()
