import logging
from dataclasses import dataclass
from enum import Enum
from typing import Optional

from src.config import settings
from src.utils.redis_client import redis_client

logger = logging.getLogger(__name__)

_GLOBAL_TPM_KEY = "budget:global:tpm"
_GLOBAL_RPM_KEY = "budget:global:rpm"
_CUSTOMER_TPM_KEY = "budget:customer:{customer_id}:tpm"

_RESERVE_TOKENS_SCRIPT = """
local global_key     = KEYS[1]
local customer_key   = KEYS[2]
local global_limit   = tonumber(ARGV[1])
local customer_limit = tonumber(ARGV[2])
local tokens         = tonumber(ARGV[3])
local ttl            = tonumber(ARGV[4])

local global_used   = tonumber(redis.call('GET', global_key) or 0)
local customer_used = tonumber(redis.call('GET', customer_key) or 0)

if global_used + tokens > global_limit then
    return {-1, global_used, customer_used}
end

if customer_limit > 0 and customer_used + tokens > customer_limit then
    return {-2, global_used, customer_used}
end

local new_global   = redis.call('INCRBY', global_key, tokens)
redis.call('EXPIRE', global_key, ttl)
local new_customer = redis.call('INCRBY', customer_key, tokens)
redis.call('EXPIRE', customer_key, ttl)

return {1, new_global, new_customer}
"""

_ADJUST_TOKENS_SCRIPT = """
local global_key   = KEYS[1]
local customer_key = KEYS[2]
local delta        = tonumber(ARGV[1])
local ttl          = tonumber(ARGV[2])

if delta ~= 0 then
    local new_global   = redis.call('INCRBY', global_key, delta)
    redis.call('EXPIRE', global_key, ttl)
    local new_customer = redis.call('INCRBY', customer_key, delta)
    redis.call('EXPIRE', customer_key, ttl)
end
return 1
"""


class BudgetDecision(Enum):
    APPROVED = "approved"
    GLOBAL_LIMIT_HIT = "global_limit_hit"
    CUSTOMER_LIMIT_HIT = "customer_limit_hit"


@dataclass
class BudgetResult:
    decision: BudgetDecision
    global_tpm_used: int
    global_tpm_limit: int
    customer_tpm_used: int
    customer_tpm_limit: int
    tokens_requested: int

    @property
    def approved(self) -> bool:
        return self.decision == BudgetDecision.APPROVED

    @property
    def global_utilization(self) -> float:
        if self.global_tpm_limit == 0:
            return 0.0
        return self.global_tpm_used / self.global_tpm_limit


class TokenBudgetManager:
    def __init__(
        self,
        global_tpm_limit: Optional[int] = None,
        global_rpm_limit: Optional[int] = None,
    ):
        self._global_tpm_limit = global_tpm_limit or settings.LLM_TOKENS_PER_MINUTE
        self._global_rpm_limit = global_rpm_limit or settings.LLM_REQUESTS_PER_MINUTE
        self._window_ttl = 62

    async def reserve(
        self,
        customer_id: str,
        estimated_tokens: int,
        customer_tpm_limit: int = 0,
    ) -> BudgetResult:
        global_key = _GLOBAL_TPM_KEY
        customer_key = _CUSTOMER_TPM_KEY.format(customer_id=customer_id)

        result = await redis_client.eval(
            _RESERVE_TOKENS_SCRIPT,
            2,
            global_key,
            customer_key,
            str(self._global_tpm_limit),
            str(customer_tpm_limit),
            str(estimated_tokens),
            str(self._window_ttl),
        )

        code, global_used, customer_used = int(result[0]), int(result[1]), int(result[2])

        decision = {
            1: BudgetDecision.APPROVED,
            -1: BudgetDecision.GLOBAL_LIMIT_HIT,
            -2: BudgetDecision.CUSTOMER_LIMIT_HIT,
        }.get(code, BudgetDecision.GLOBAL_LIMIT_HIT)

        budget_result = BudgetResult(
            decision=decision,
            global_tpm_used=global_used,
            global_tpm_limit=self._global_tpm_limit,
            customer_tpm_used=customer_used,
            customer_tpm_limit=customer_tpm_limit,
            tokens_requested=estimated_tokens,
        )

        if not budget_result.approved:
            logger.warning(
                "budget_reserve_denied",
                extra={
                    "customer_id": customer_id,
                    "reason": decision.value,
                    "global_tpm_used": global_used,
                    "global_tpm_limit": self._global_tpm_limit,
                    "customer_tpm_used": customer_used,
                    "customer_tpm_limit": customer_tpm_limit,
                    "tokens_requested": estimated_tokens,
                },
            )
        else:
            self._emit_utilization_alert(budget_result.global_utilization, global_used)

        return budget_result

    async def adjust(
        self,
        customer_id: str,
        estimated_tokens: int,
        actual_tokens: int,
    ) -> None:
        delta = actual_tokens - estimated_tokens
        if delta == 0:
            return

        await redis_client.eval(
            _ADJUST_TOKENS_SCRIPT,
            2,
            _GLOBAL_TPM_KEY,
            _CUSTOMER_TPM_KEY.format(customer_id=customer_id),
            str(delta),
            str(self._window_ttl),
        )

    async def get_utilization(self) -> float:
        used = int(await redis_client.get(_GLOBAL_TPM_KEY) or 0)
        if self._global_tpm_limit == 0:
            return 0.0
        return min(1.0, used / self._global_tpm_limit)

    async def get_customer_utilization(self, customer_id: str, customer_limit: int) -> float:
        if customer_limit == 0:
            return 0.0
        used = int(await redis_client.get(_CUSTOMER_TPM_KEY.format(customer_id=customer_id)) or 0)
        return min(1.0, used / customer_limit)

    def _emit_utilization_alert(self, utilization: float, global_used: int) -> None:
        if utilization >= settings.RATE_LIMIT_CRITICAL_THRESHOLD:
            logger.error(
                "rate_limit_critical",
                extra={
                    "global_tpm_used": global_used,
                    "global_tpm_limit": self._global_tpm_limit,
                    "utilization_pct": round(utilization * 100, 1),
                },
            )
        elif utilization >= settings.RATE_LIMIT_WARN_THRESHOLD:
            logger.warning(
                "rate_limit_warning",
                extra={
                    "global_tpm_used": global_used,
                    "global_tpm_limit": self._global_tpm_limit,
                    "utilization_pct": round(utilization * 100, 1),
                },
            )

    async def increment_rpm(self) -> int:
        count = await redis_client.incr(_GLOBAL_RPM_KEY)
        await redis_client.expire(_GLOBAL_RPM_KEY, self._window_ttl)
        return count

    async def get_current_rpm(self) -> int:
        return int(await redis_client.get(_GLOBAL_RPM_KEY) or 0)

    async def get_backpressure_factor(self) -> float:
        utilization = await self.get_utilization()
        warn = settings.RATE_LIMIT_WARN_THRESHOLD
        critical = settings.RATE_LIMIT_CRITICAL_THRESHOLD

        if utilization <= warn:
            return 0.0
        elif utilization >= critical:
            return 0.95
        else:
            return (utilization - warn) / (critical - warn) * 0.90


token_budget = TokenBudgetManager()
