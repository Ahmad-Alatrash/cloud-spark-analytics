"""Validate job parameters before submission. No arbitrary code is accepted."""
from pydantic import BaseModel, Field, model_validator
from typing import Literal
from config import TASKS, WORKERS

class JobRequest(BaseModel):
    dataset_id: str = Field(pattern=r"^[0-9a-f]{32}$")
    task: Literal["inspect","prepare","regression","kmeans","correlation","aggregate"]
    workers: Literal[1, 2, 4, 8] = 1
    missing: Literal["keep","drop","fill"] = "keep"
    duplicates: bool = False
    features: list[str] = Field(default_factory=list, max_length=32)
    target: str | None = None
    group: str | None = None
    metric: str | None = None
    k: int = Field(default=3, ge=2, le=20)
    benchmark: bool = False

    @model_validator(mode="after")
    def check(self):
        if len(set(self.features)) != len(self.features):
            raise ValueError("Feature columns must be unique")
        if self.task in ("regression","kmeans","correlation") and not self.features:
            raise ValueError("Select numeric feature columns")
        if self.task == "regression":
            if not self.target: raise ValueError("Select a numeric target for regression")
            if self.target in self.features: raise ValueError("Target cannot also be a feature")
        if self.task == "correlation" and len(self.features) < 2:
            raise ValueError("Select at least two numeric features")
        if self.task == "aggregate" and not self.group:
            raise ValueError("Select a grouping column")
        return self
