"""Replica settings. Required means explicitly set by the reference deployment."""

from dataclasses import dataclass
from typing import Dict


@dataclass(frozen=True)
class Config:
    name: str
    type: str
    default: str
    roles: Dict[str, str]
    description: str

    @property
    def kind(self):
        return "args" if self.name.startswith("--") else "env"


MASTER_REQUIRED = {"master": "required"}
MASTER_OPTIONAL = {"master": "optional"}
CLIENT_REQUIRED = {"client": "required"}
CLIENT_OPTIONAL = {"client": "optional"}
EMBEDDED_REQUIRED = {"embedded-client": "required"}
EMBEDDED_OPTIONAL = {"embedded-client": "optional"}

BOTH_CLIENTS_OPTIONAL = {
    "client": "optional",
    "embedded-client": "optional",
}
ALL_REQUIRED = {
    "master": "required",
    "client": "required",
    "embedded-client": "required",
}
ALL_OPTIONAL = {
    "master": "optional",
    "client": "optional",
    "embedded-client": "optional",
}
