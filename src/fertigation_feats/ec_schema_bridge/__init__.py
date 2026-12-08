"""Multi-generation schema bridge across v1 EC/pH, v2 osmotic bins, and v3 NPK ion ratios."""

from fertigation_feats.ec_schema_bridge.contracts import (
    BridgedSchemaRecord,
    OsmoticBinRule,
    SchemaMigrationReport,
)
from fertigation_feats.ec_schema_bridge.service import EcSchemaBridgeService

__all__ = [
    "BridgedSchemaRecord",
    "EcSchemaBridgeService",
    "OsmoticBinRule",
    "SchemaMigrationReport",
]
