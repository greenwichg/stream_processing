"""Spark/Sqoop-style batch processor for ETL workloads.

Handles large-scale batch data extraction, transformation,
and loading between databases and the data lake.
"""

import time
from enum import Enum
from typing import Any, Callable


class BatchStatus(Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    FAILED = "failed"


class BatchJob:
    """Represents a single batch processing job."""

    def __init__(self, job_id: str, source: str, sink: str,
                 transform_fn: Callable[[list[dict]], list[dict]] | None = None):
        self.job_id = job_id
        self.source = source
        self.sink = sink
        self._transform_fn = transform_fn
        self.status = BatchStatus.PENDING
        self.started_at: float | None = None
        self.completed_at: float | None = None
        self.input_count = 0
        self.output_count = 0
        self.error: str | None = None

    def run(self, data: list[dict]) -> list[dict]:
        self.status = BatchStatus.RUNNING
        self.started_at = time.time()
        self.input_count = len(data)

        try:
            if self._transform_fn:
                result = self._transform_fn(data)
            else:
                result = data

            self.output_count = len(result)
            self.status = BatchStatus.COMPLETED
            self.completed_at = time.time()
            return result
        except Exception as e:
            self.status = BatchStatus.FAILED
            self.completed_at = time.time()
            self.error = str(e)
            raise

    @property
    def duration_seconds(self) -> float | None:
        if self.started_at and self.completed_at:
            return self.completed_at - self.started_at
        return None

    def to_dict(self) -> dict:
        return {
            "job_id": self.job_id,
            "source": self.source,
            "sink": self.sink,
            "status": self.status.value,
            "input_count": self.input_count,
            "output_count": self.output_count,
            "duration_seconds": self.duration_seconds,
            "error": self.error,
        }


class BatchProcessor:
    """Orchestrates batch ETL jobs with partitioning and checkpointing."""

    def __init__(self, name: str, partition_size: int = 10000):
        self.name = name
        self._partition_size = partition_size
        self._jobs: list[BatchJob] = []
        self._extractors: dict[str, Callable[[], list[dict]]] = {}
        self._loaders: dict[str, Callable[[list[dict]], int]] = {}
        self._total_processed = 0

    def register_extractor(self, source: str,
                           extractor: Callable[[], list[dict]]) -> None:
        self._extractors[source] = extractor

    def register_loader(self, sink: str,
                        loader: Callable[[list[dict]], int]) -> None:
        self._loaders[sink] = loader

    def create_job(self, job_id: str, source: str, sink: str,
                   transform_fn: Callable[[list[dict]], list[dict]] | None = None
                   ) -> BatchJob:
        job = BatchJob(job_id, source, sink, transform_fn)
        self._jobs.append(job)
        return job

    def run_job(self, job: BatchJob, data: list[dict] | None = None) -> list[dict]:
        if data is None:
            extractor = self._extractors.get(job.source)
            if extractor is None:
                raise ValueError(f"No extractor for source: {job.source}")
            data = extractor()

        results = job.run(data)
        self._total_processed += job.output_count

        loader = self._loaders.get(job.sink)
        if loader:
            loader(results)

        return results

    def run_partitioned(self, job_id: str, source: str, sink: str,
                        data: list[dict],
                        transform_fn: Callable[[list[dict]], list[dict]] | None = None
                        ) -> list[dict]:
        all_results = []
        partitions = [
            data[i:i + self._partition_size]
            for i in range(0, len(data), self._partition_size)
        ]

        for i, partition in enumerate(partitions):
            partition_id = f"{job_id}_part_{i}"
            job = self.create_job(partition_id, source, sink, transform_fn)
            results = self.run_job(job, partition)
            all_results.extend(results)

        return all_results

    def get_job(self, job_id: str) -> BatchJob | None:
        for job in self._jobs:
            if job.job_id == job_id:
                return job
        return None

    @property
    def total_processed(self) -> int:
        return self._total_processed

    @property
    def job_count(self) -> int:
        return len(self._jobs)

    def job_summary(self) -> dict[str, int]:
        summary: dict[str, int] = {}
        for job in self._jobs:
            status = job.status.value
            summary[status] = summary.get(status, 0) + 1
        return summary

    def metrics(self) -> dict:
        return {
            "name": self.name,
            "total_processed": self._total_processed,
            "jobs": len(self._jobs),
            "job_summary": self.job_summary(),
            "partition_size": self._partition_size,
        }

    def __repr__(self) -> str:
        return (
            f"BatchProcessor({self.name}, "
            f"jobs={len(self._jobs)}, "
            f"processed={self._total_processed})"
        )
