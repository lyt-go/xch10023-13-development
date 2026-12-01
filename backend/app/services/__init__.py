"""领域服务注册表：通用资源路由按模块 key 分派到独立业务服务。"""
from __future__ import annotations

from app.services.base import BaseModuleService
from app.services.endpoint import EndpointService
from app.services.route import RouteService
from app.services.payload import PayloadService
from app.services.producer import ProducerService
from app.services.consumer import ConsumerService
from app.services.partition import PartitionService
from app.services.claim import ClaimService
from app.services.receipt import ReceiptService
from app.services.retry import RetryService
from app.services.quarantine import QuarantineService
from app.services.replay import ReplayService
from app.services.replay_receipt import ReplayReceiptService
from app.services.cursor import CursorService
from app.services.window import WindowService
from app.services.batch import BatchService
from app.services.retention import RetentionService
from app.services.audit import AuditService
from app.services.notice import NoticeService
from app.services.handover import HandoverService

SERVICES: dict[str, BaseModuleService] = {
    "endpoint": EndpointService(),
    "route": RouteService(),
    "payload": PayloadService(),
    "producer": ProducerService(),
    "consumer": ConsumerService(),
    "partition": PartitionService(),
    "claim": ClaimService(),
    "receipt": ReceiptService(),
    "retry": RetryService(),
    "quarantine": QuarantineService(),
    "replay": ReplayService(),
    "replay_receipt": ReplayReceiptService(),
    "cursor": CursorService(),
    "window": WindowService(),
    "batch": BatchService(),
    "retention": RetentionService(),
    "audit": AuditService(),
    "notice": NoticeService(),
    "handover": HandoverService(),
}


def service_for(module: str) -> BaseModuleService | None:
    return SERVICES.get(module)
