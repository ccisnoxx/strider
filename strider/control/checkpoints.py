"""独立恢复的接续凭据。库存封存证明内容，签发记录限定哪次接续仍可使用。"""

from collections.abc import Callable
from dataclasses import dataclass
from hashlib import sha256
import re
from typing import Any
from uuid import uuid4

from redis.exceptions import RedisError, WatchError

from strider.control.history import HistoryConflict, HistoryDisputed, HistoryUnavailable, RecoveryHistory
from strider.control.receipt_registry import ReceiptUnconfirmed
from strider.core.exceptions import RecoveryRejectedError
from strider.core.serialization import safe_dumps
from strider.queue.redis_lease import (
    REDIS_SOURCE_LUA, WatchedCommit, WatchedCommitAborted, control_indexes, recovery_pipeline,
)


def _digest(value: str) -> str:
    return sha256(value.encode()).hexdigest()


@dataclass(frozen=True)
class RecoveryCheckpoint:
    ticket: str
    seal: str
    owner_digest: str
    revoked: bool = True

    @property
    def authority(self) -> str:
        return self.ticket.split(":")[2] if self.ticket.startswith("v2:w:") else ""

    @property
    def cursor(self) -> str:
        parts = self.ticket.split(":")
        return parts[4].removeprefix("-") if len(parts) == 6 else ""

    @property
    def previous_witness(self) -> str:
        parts = self.ticket.split(":")
        return parts[3] if len(parts) == 6 else ""

    @classmethod
    def parse(cls, value: object) -> "RecoveryCheckpoint":
        if isinstance(value, str):
            match = re.fullmatch(
                r"(v2:(?:w:[0-9a-f]{32}(?::[0-9a-f]{64}:(?:-|[0-9a-f]{32}))?|c):[0-9a-f]{32})"
                r":[0-9a-f]{64}:([0-9a-f]{64}):([0-9a-f]{64})", value,
            )
            if match:
                return cls(match[1], match[3], match[2])
            # 旧格式只用于读取已受理的运行和判重，不能重新签发 START。
            old = re.fullmatch(r"v1:[0-9a-f]{64}:([01]):([0-9a-f]{64})", value)
            if old:
                return cls("v1", old[2], "", old[1] == "1")
        raise RecoveryRejectedError("恢复检查点格式无效")

    @classmethod
    def issue(cls, witness: "WitnessSnapshot | None", seal: str, owner: str) -> "RecoveryCheckpoint":
        issuer = f"w:{witness.authority}:{witness.digest}:{witness.expected_cursor or '-'}" if witness else "c"
        ticket = f"v2:{issuer}:{uuid4().hex}"
        return cls(ticket, seal, _digest(owner))

    def encode(self, namespace: str, raw: str, successor: str) -> str:
        header = _digest(safe_dumps([self.ticket, namespace, raw, successor, self.owner_digest, self.seal]))
        return f"{self.ticket}:{header}:{self.owner_digest}:{self.seal}"

    def matches_owner(self, observed: str) -> bool:
        if self.owner_digest:
            return _digest(observed) == self.owner_digest
        return not self.revoked or observed.startswith("!")


# 每一步均在实际执行节点核对主库。只有重新冻结可以在三方证据一致时更换来源。
_PRIMARY = REDIS_SOURCE_LUA + """
local primary = redis_primary()
if not primary or primary == '' then return nil end
local key = KEYS[1]
local event, archive, external, control = table.remove(ARGV), table.remove(ARGV), table.remove(ARGV), table.remove(ARGV)
-- 见证可能比两端领先一步。来源检查须先于任何 sync 回复，否则会把切换后的记录补入可信历史。
local selected = table.remove(ARGV)
if selected ~= '' and selected ~= primary then return nil end
local function proof()
    local row = redis.call('HMGET', key, 'authority', 'source', 'state', 'revision', 'cursor', 'pending')
    return redis.sha1hex(cjson.encode({key, archive, row}))
end
local function link(before, operation, evidence)
    return redis.sha1hex(before .. ':' .. operation .. ':' .. evidence)
end

local old, parent, operation = unpack(redis.call('HMGET', key, 'head', 'parent', 'event'))
local before = proof()
local original_control = control
local detached = operation and string.match(operation, '^close:detached:([^:]+):')
local isolated_close = false
local latch = redis.call('HGET', key, 'closing')
if not old then
    if control ~= '' or external ~= '' or redis.call('EXISTS', key) ~= 0 then return nil end
    old = ''
else
    if not parent or not operation or redis.call('PTTL', key) ~= -1
        or old ~= link(parent, operation, before) then return nil end
    local closing = string.sub(event, 1, 6) == 'close:'
    local sealed = string.sub(control, 1, 1) == '!'
    if sealed then control = string.sub(control, 2) end
    local takeover = string.sub(event, 1, 9) == 'takeover:'
    if latch and (latch ~= old or not (closing or takeover)) then return nil end
    -- 未启用库外历史时，断链关闭只准在最初查证的位置重复收尾。不能把它补成连续历史。
    if detached then
        if not closing or archive ~= '' or original_control ~= detached then return nil end
        isolated_close = true
    end
    if closing and ARGV[8] ~= '' and operation ~= ARGV[8] .. ':' .. redis.sha1hex(ARGV[3])
        and operation ~= event .. ':' .. redis.sha1hex(ARGV[3]) then
        -- 首报超时、关闭先到时，仅原激活位置可被关闭。其他请求已报到就不能撤销胜者。
        local state = redis.call('HGET', key, 'state')
        local ticket = string.sub(ARGV[5], 8)
        if state == 'admitting:' .. ticket or state == 'admitted:' .. ticket then
            return {'other-admission'}
        end
        if ARGV[9] ~= old or string.sub(operation, 1, 7) ~= 'active:' or state ~= ARGV[2] then return nil end
    end
    local revoke_only = closing and (ARGV[7] == 'revoke-only' or ARGV[7] == 'disputed')
    local admission = string.sub(operation, 1, 6) == 'admit:' or string.sub(operation, 1, 7) == 'accept:'
    local adjacent = (control == old or control == parent)
        and (archive == '' or external == old or external == parent)
    if admission and closing then
        -- 预留补偿只属于这次请求。先检查归属，再封住首报，错代和重复信封都不能影响胜者。
        local authority, revision, state = unpack(redis.call('HMGET', key, 'authority', 'revision', 'state'))
        local token = string.sub(ARGV[5], 8)
        if authority ~= ARGV[1] or revision ~= ARGV[3] or ARGV[2] == ARGV[6]
            or (state ~= 'admitting:' .. token and state ~= 'admitted:' .. token) then return nil end
        -- 读不到发布位置时，只在原见证上禁止放行，保留可能尚未补齐的唯一前驱。
        if ARGV[7] == 'revoke-only' then
            redis.call('HSET', key, 'closing', old)
            return {'seal', parent, old}
        end
        -- 关闭已确认的首报也必须先封控制位置，挡住查证后迟到的心跳、续租和业务授权。
        -- 已封闭但库外首报仍落后时，先在本次见证上恢复关闭标记，再补记。
        if not revoke_only and adjacent and (not sealed or (archive ~= '' and external ~= old)) then
            redis.call('HSET', key, 'closing', old)
            return {'sync', false, parent, operation, before, old}
        end
    end
    if not revoke_only and not isolated_close and (old ~= control or (archive ~= '' and old ~= external)) then
        -- 最多允许补齐当前记录直接指向的一步。落后多个事件或指向别的分支时拒绝。
        -- 只恢复控制端时，关闭可以先封住这个位置。恢复历史时须带着封闭标记补齐原事件。
        if adjacent then
            -- 业务事件只差一步也可能已经放行过保活。先认领同一次执行的关闭，再封住控制端并补记。
            -- 上次控制写失败时可能只有见证留下 closing，重试不能依赖控制端已经带 !。
            local interrupt = false
            if closing and ARGV[2] ~= ARGV[6] and (not sealed or latch == old) then
                local authority, revision, state = unpack(redis.call('HMGET', key, 'authority', 'revision', 'state'))
                local admitted = 'admitted:' .. string.sub(ARGV[5], 8)
                if authority == ARGV[1] and revision == ARGV[3]
                    and (state == ARGV[2] or state == ARGV[6] or state == admitted) then
                    redis.call('HSET', key, 'closing', old)
                    interrupt = true
                end
            end
            return {'sync', interrupt, parent, operation, before, old}
        end
        -- 断链时仅允许按同一核销序号关闭执行。保留各端原历史，禁止把分歧抹平后重新签发。
        -- 不同时间读取的三端可能只是并发推进，复读仍是同一分歧才写断链撤销。
        if string.sub(event, 1, 6) ~= 'close:' or ARGV[7] ~= old then return {'changed', old} end
        isolated_close = true
    end
end
local cancelled_before_prepare = false
local function change()
"""

_RESULT = """
end
local result = change()
if result == 'seal' then return {'seal', parent, old} end
if result == 'seal-parent' then return {'seal', parent, parent} end
if not result then return nil end
local evidence = proof()
if before == evidence and not cancelled_before_prepare then
    -- 重复撤销没有新事实。保留分歧时的原始前驱，避免每次重试都再扩大一步缺口。
    if isolated_close and not detached then return nil end
    return {'ok', result}
end
if isolated_close and archive == '' then
    -- 封闭值只用于补齐对应首报，不能去掉前缀当作断链退出依据。
    local origin = #original_control == 40 and string.match(original_control, '^[0-9a-f]+$') or '-'
    event = 'close:detached:' .. origin .. ':' .. string.sub(event, 7)
end
-- 记录变更后的核销序号摘要。补记历史位置不会赋予旧控制记录撤销新激活的资格。
local revision = redis.call('HGET', key, 'revision')
-- 预留同时绑定前后两个序号，供控制提交前或提交中的断链撤销核对。正式激活只记录新序号。
if string.sub(event, 1, 9) == 'reserved:' then event = event .. ':' .. redis.sha1hex(ARGV[3]) end
if revision and revision ~= '' then event = event .. ':' .. redis.sha1hex(revision) end
local head = link(old, event, evidence)
redis.call('HSET', key, 'head', head, 'parent', old, 'event', event)
if string.sub(event, 1, 6) == 'close:' then redis.call('HDEL', key, 'closing') end
if isolated_close then
    if archive == '' then return {'ok', result} end
    -- 旧见证只关闭匹配的执行。库外记录不同步时，须另凭当前控制记录确认撤销归属。
    if external ~= old then return nil end
end
return {'ok', result, old, event, evidence, head}
"""

# 已经查验的链头绑定了来源、执行身份、游标、待核序号和库外链身份。只读复算，
# 不走补记或重试路径，避免把本次事务换到另一位置。_PRIMARY 的 sync、changed 也不是成功。
_AT_COMMIT = _PRIMARY + """
    return old ~= '' and old == control and redis.call('HGET', key, 'source') == primary
end
return change()
"""

_CURRENT = _PRIMARY + """
if redis.call('EXISTS', key) == 0 and ARGV[1] == '' then
    redis.call('HSET', key, 'authority', ARGV[2], 'state', ARGV[3], 'revision', '', 'cursor', '', 'source', primary, 'pending', '')
end
if redis.call('PTTL', key) ~= -1 then return nil end
local row = redis.call('HMGET', key, 'authority', 'state', 'revision', 'cursor', 'source', 'pending')
row[7] = primary
return row
""" + _RESULT

# state 标识接续许可，revision 标识本次核销，cursor 与业务脚本核销的最后一次队列操作对应。
_ROW = _PRIMARY + """
local authority, state, revision, cursor, source, pending = unpack(
    redis.call('HMGET', key, 'authority', 'state', 'revision', 'cursor', 'source', 'pending'))
if redis.call('PTTL', key) ~= -1 or authority ~= ARGV[1] or not state
    or not revision or not pending or not cursor or (cursor ~= '' and (#cursor ~= 32 or not string.match(cursor, '^%x+$')))
    or (ARGV[4] ~= '*' and cursor ~= ARGV[4]) then return nil end
"""

_MATCH = _ROW + """
if revision ~= ARGV[3] then return nil end
"""

_CAS = _MATCH + """
if state ~= ARGV[2] then return nil end
if ARGV[7] then
    if source ~= ARGV[7] or pending ~= ARGV[8] then return nil end
    -- 只有业务封存内已经观察到同一待核序号时，接续才能完成上代未送达的确认。
    if pending ~= '' then redis.call('HSET', key, 'cursor', pending, 'pending', '') end
elseif source ~= primary or pending ~= '' then return nil end
redis.call('HSET', key, 'state', ARGV[5], 'revision', ARGV[6], 'source', primary)
return 1
""" + _RESULT

_HELD = _MATCH + """
if state ~= ARGV[2] or primary ~= source or (ARGV[5] ~= '' and old ~= ARGV[5]) or pending ~= '' then return nil end
return 1
""" + _RESULT

# 仅检查当前许可。断链或主库切换不能当作从未预留，也不能据此判定进程已退出。
_TAKEOVER = _ROW + """
if source ~= primary or pending ~= '' then return nil end
if state == 'spent:' .. ARGV[2] and revision == ARGV[3] then return latch and 'retired' or 'available' end
if state == 'reserved:' .. ARGV[2] .. ':' .. ARGV[3]
    or (state == 'closed:' .. ARGV[2] and revision == ARGV[3]) then return 'retired' end
return nil
""" + _RESULT

# 关闭不采纳新来源。故障切换后仍能撤销精确匹配的旧激活，同一调用也可补确认。
_CLOSE = _ROW + """
-- 控制提交前只能按原发布序号收回预留，提交后也可按新序号收回。正式激活后只认新序号。
local ticket = string.sub(ARGV[5], 8)
local reservation = 'reserved:' .. ticket .. ':'
local activated = ARGV[2] ~= ARGV[6]
local reserved = state == reservation .. ARGV[3] and not activated and pending == ''
local activating = state == reservation .. string.sub(state, -32)
local owned = state == ARGV[5] or state == ARGV[2] or state == ARGV[6]
    or (activated and (activating or state == 'admitting:' .. ticket or state == 'admitted:' .. ticket))
if not reserved and (revision ~= ARGV[3] or not owned) then return nil end
if state == ARGV[5] then
    -- 上次关闭已提交但回包丢失。历史仍不可读时也要打断控制端已查证的在途事务。
    if activated and ARGV[7] == 'revoke-only' and not detached and (control == parent or control == '')
        and string.sub(operation, 1, 6) == 'close:' then return 'seal-parent' end
    return pending
end
if ARGV[7] == 'revoke-only' then
    -- 任一端仍在前驱，关闭就不能越过这次未补齐的事件。控制位置未知时也只做原位撤销。
    if latch or string.sub(original_control, 1, 1) == '!' or control ~= old or (archive ~= '' and external ~= old) then
        redis.call('HSET', key, 'closing', old)
        return activated and 'seal' or nil
    end
end
redis.call('HSET', key, 'state', ARGV[5], 'revision', ARGV[3])
return pending
""" + _RESULT

_LIVE = _MATCH + """
if primary ~= source then return nil end
-- 成功封存后只有监督续租能通过，避免在控制端写入回执前把正常收尾变成 STOP。
local ticket = string.sub(ARGV[2], 8)
local finishing = 'finishing:' .. ticket
if ARGV[5] == 'closed' then
    -- 断链时允许撤销原序号，但成功结算必须重新读到各端一致的关闭记录。
    if state ~= 'closed:' .. ticket or pending ~= '' then return nil end
    return cursor
end
local admitting = 'admitting:' .. ticket
local admitted = 'admitted:' .. ticket
if ARGV[5] == 'admit' then
    -- 不以控制库首次心跳作为唯一的消费证据。已核销的激活信封不能再次报到。
    if state ~= ARGV[2] or cursor ~= ARGV[6] or pending ~= '' then return nil end
    redis.call('HSET', key, 'state', admitting)
    return cursor
end
if ARGV[5] == 'sealed' or ARGV[5] == 'admitting' or ARGV[5] == 'accept' then
    local expected = ARGV[5] == 'sealed' and finishing or admitting
    if state ~= expected or old ~= ARGV[6] or pending ~= '' then return nil end
    if ARGV[5] == 'accept' then redis.call('HSET', key, 'state', admitted) end
    return cursor
end
-- 控制提交前后都不能靠普通心跳补签首次报到。监督续租可以与报到并发。
if state == admitting and ARGV[5] == 'supervise' then return cursor end
-- 查权时读到的控制快照可能早于首报。把心跳条件交给最终控制脚本裁决。
if state == admitted then
    if ARGV[5] == 'check' or ARGV[5] == 'supervise' then return 'admitted' end
    if ARGV[8] ~= '1' then return nil end
end
local reserved = state == 'reserved:' .. ticket .. ':' .. string.sub(state, -32)
if state ~= ARGV[2] and state ~= admitted and not (ARGV[5] == 'supervise' and (state == finishing or reserved))
    and not (ARGV[5] == 'refund' and state == 'closed:' .. ticket) then return nil end
if ARGV[5] == 'prepare' then
    -- 只允许已在业务脚本落地的序号收敛。旧值仍在时不能猜测是未送达还是业务库已回退。
    if pending ~= '' then
        if pending ~= ARGV[6] then return nil end
        cursor = pending
    elseif cursor ~= ARGV[6] then return nil end
    redis.call('HSET', key, 'cursor', cursor, 'pending', ARGV[7])
elseif ARGV[5] == 'dispatch' or ARGV[5] == 'commit' or ARGV[5] == 'refund' then
    -- 透明重试可能只收到补记指示。补齐后只确认本次回执，不能借用别的请求或重发业务事务。
    if pending == '' and operation == event .. ':' .. redis.sha1hex(revision)
        and ((ARGV[5] == 'commit' and cursor == ARGV[7]) or (ARGV[5] == 'refund' and cursor == ARGV[6])) then
        return cursor
    end
    -- 超时的 prepare 可能比补偿更晚抵达。只在原请求查验的同一位置记一次取消，
    -- 让迟到命令的前驱失效，不改变原游标或代为确认上一次待核写入。
    if ARGV[5] == 'refund' and ARGV[9] == old and state ~= 'closed:' .. ticket
        and ((pending == '' and cursor == ARGV[6]) or (pending ~= '' and pending == ARGV[6])) then
        cancelled_before_prepare = true
        return cursor
    end
    if pending == '' or pending ~= ARGV[7] or cursor ~= ARGV[6] then return nil end
    if ARGV[5] == 'dispatch' then return cursor end
    if ARGV[5] == 'commit' then cursor = pending end
    redis.call('HSET', key, 'cursor', cursor, 'pending', '')
elseif ARGV[5] == 'verify' then
    if pending ~= '' or cursor ~= ARGV[6] then return nil end
elseif ARGV[5] == 'finish' then
    -- 在同一脚本中禁止新操作并排除尚未对账的写入，再让控制端提交成功回执。
    if pending ~= '' then return nil end
    redis.call('HSET', key, 'state', finishing)
end
return cursor
""" + _RESULT


@dataclass(frozen=True)
class WitnessSnapshot:
    authority: str
    state: str
    revision: str
    cursor: str
    source: str
    pending: str
    primary: str

    @property
    def expected_cursor(self) -> str:
        return self.pending or self.cursor

    @property
    def digest(self) -> str:
        # 控制端已换票、见证端签发未送达时，只接受发起那次 CAS 的精确原值。
        return _digest(safe_dumps([self.authority, self.state, self.revision, self.cursor, self.source, self.pending]))


@dataclass(frozen=True)
class Reservation:
    revision: str
    checked_head: Callable[[], str]
    refund: Callable[[bool], None]

    def __call__(self, *, stopped: bool = False) -> None:
        self.refund(stopped)


def _text(value: Any) -> str:
    return value.decode() if isinstance(value, bytes) else value


_CONTROL_ACCESS = REDIS_SOURCE_LUA + """
-- 业务 EXEC 已核销游标。读头及发布确认时仍须属于原执行，不能向失权的 Worker 交付租约。
local function control_matches(source, revision, token)
    if not source or source == '' or redis_primary() ~= source then return false end
    if not KEYS[2] then return true end
    local raw = redis.call('GET', KEYS[2])
    local rec = raw and cjson.decode(raw)
    local t = redis.call('TIME')
    return rec and rec.run_context and rec.seed_control_source == source and rec.witness_revision == revision
        and rec.recovery_checkpoint == token and type(rec.seed_generation) == 'string'
        and 'history:' .. rec.seed_generation == ARGV[1] and running_indexes(KEYS[3], KEYS[4], rec.run_id)
        and latest_recovery(KEYS[1], rec) and active_execution(rec, tonumber(t[1]) + tonumber(t[2]) / 1000000)
end
"""

_CONTROL_HEAD = _CONTROL_ACCESS + """
if not control_matches(ARGV[2], ARGV[3], ARGV[4]) or redis.call('PTTL', KEYS[1]) ~= -1 then return nil end
return redis.call('HGET', KEYS[1], ARGV[1]) or ''
"""


_CONTROL_HISTORY = _CONTROL_ACCESS + """
local interrupt = #KEYS == 2
if not interrupt and ARGV[4] and not control_matches(ARGV[4], ARGV[5], ARGV[6]) then return 0 end
if interrupt then
    -- 即使封闭值已存在或位置冲突，同次执行的在途 WATCH 仍须失效。保留原值和 TTL。
    local raw = redis.call('GET', KEYS[2])
    if raw then
        local rec = cjson.decode(raw)
        if rec.witness_revision == ARGV[4] and rec.recovery_checkpoint == ARGV[5] then
            redis.call('SET', KEYS[2], raw, 'KEEPTTL')
        end
    end
end
-- 中断在途事务不证明历史连续。只允许原前驱、同一结果或封住刚补齐的同一位置。
if redis.call('PTTL', KEYS[1]) ~= -1 then return 0 end
local current = redis.call('HGET', KEYS[1], ARGV[1]) or ''
if current == ARGV[3] then return 1 end
if ARGV[2] == ARGV[3] then return 0 end
if current ~= ARGV[2] and not (interrupt and ARGV[3] == '!' .. current) then return 0 end
redis.call('HSET', KEYS[1], ARGV[1], ARGV[3])
return 1
"""


_DISPUTED_CLOSE = REDIS_SOURCE_LUA + """
-- 见证缺失或早于激活时，只允许控制库当前已经停止的同一执行留下撤销事实。
-- 返回控制库能证明的位置。由历史文件核实该位置到当前链头没有换代。
local raw = redis.call('GET', KEYS[1])
if not raw or not redis_primary() then return nil end
local rec = cjson.decode(raw)
if rec.seed_generation ~= ARGV[1] or rec.recovery_checkpoint ~= ARGV[2]
    or rec.witness_revision ~= ARGV[3] or rec.successor_run_id ~= cjson.null then return nil end
-- 断链关闭可能已生效但没有可发布的结果。中断同代事务后仍须独立核实退出依据。
if ARGV[4] == '1' then redis.call('SET', KEYS[1], raw, 'KEEPTTL') end
if not latest_recovery(KEYS[2], rec) then return nil end
local retired = (rec.status == 'failed' or rec.status == 'stopped') and rec.activation_stage ~= 'activated'
local fenced = (tonumber(rec.owner_epoch) or 0) > 0 and (tonumber(rec.termination_fenced_epoch) or 0) >= rec.owner_epoch
if not retired and not fenced and rec.status ~= 'stopping' and not rec.seed_revoked and not rec.exit_proof_json
    and type(rec.terminal_receipt) ~= 'table' then return nil end
local parent = redis.call('HGET', KEYS[2], 'history:' .. ARGV[1])
if not parent or parent == '' then return nil end
return {parent, redis.sha1hex(rec.witness_revision), recovery_tip(rec)}
"""


def _control_eval(client: Any, *command: Any, interrupt: bool) -> Any:
    # 仅关闭本次执行时，允许补发一次相同的条件写来中断 WATCH。仍报告原错误，不能重放原业务。
    try:
        return client.eval(*command)
    except RedisError:
        if interrupt:
            client.eval(*command)
        raise


class AdmissionPending(WatchError):
    """首报尚未发布，监督续租不能代为确认。"""


@dataclass
class _Preparation:
    # 客户端可能吞掉传输错误、只返回重试的拒绝。补偿仍需知道原命令可以生效的前驱。
    unconfirmed_head: str = ""


@dataclass(frozen=True)
class _Closure:
    run_key: str
    generation: str
    token: str
    revision: str
    activated: bool


@dataclass(frozen=True)
class _BusinessCommit:
    run_key: str
    source: str
    revision: str
    token: str


@dataclass(frozen=True)
class RecoverySources:
    """仅绑定本次冻结或消费。下一次独立查证仍可选择已对账的一致副本。"""

    witness: str
    control: str
    business: str

    @staticmethod
    def primary(client: Any, key: str) -> str:
        selected = client.eval(REDIS_SOURCE_LUA + "return redis_primary()", 1, key)
        if not selected:
            raise RecoveryRejectedError("无法核实接续主库身份")
        return _text(selected)

    def verify_business(self, client: Any, key: str) -> None:
        if self.primary(client, key) != self.business:
            raise RecoveryRejectedError("库存核验后业务主库已改变")


class RecoveryWitness:
    """独立见证。接续链每次只保留一条持久记录，Worker 自行配置连接。"""

    def __init__(self, client: Any, namespace: str, control: Any, history: RecoveryHistory | None = None):
        self.client = client
        self.prefix = f"sc:{{{namespace}}}:recovery:"
        self._control = control
        self._counts = f"sc:{{{namespace}}}:runs:seed_counts"
        if history:
            history.bind_witness()
        self._history = history

    def worker_checkpoint(self) -> str | None:
        return self._history.worker_checkpoint() if self._history else None

    def _execute(
        self, script: str, key: str, action: str, *args: Any, control_client: Any = None,
        event: str = "", admission: str = "", closure: _Closure | None = None,
        preparation: _Preparation | None = None, selected: RecoverySources | None = None,
        commit: _BusinessCommit | None = None,
    ) -> Any:
        """见证先记录完整结果。向调用者返回许可前，控制端与可选库外历史必须确认同一条记录。"""
        # WATCH 期间复用已占用的控制连接。MULTI 之前查头和补记均立即执行。
        client = self._control if control_client is None else control_client
        field = "history:" + key.removeprefix(self.prefix)
        archive = self._history
        identity = archive.identity if archive else ""
        event = event or action + ":" + uuid4().hex
        mismatch = None
        commits = ("spent", "reserved", "active", "admit", "accept", "finish")
        full = action in commits or action in ("freeze", "issue", "admitting", "held", "sealed", "closed", "takeover")

        closing_run = closure if closure and closure.activated else None
        control_keys: tuple[str, ...] = (self._counts,)
        authority: tuple[str, ...] = (selected.control,) if selected else ()
        if commit:
            control_keys = (self._counts, commit.run_key, *control_indexes(commit.run_key)[:2])
            authority = (commit.source, commit.revision, commit.token)

        def evaluate(control: str, external: str, mode: str = "") -> Any:
            extra = (mode, admission) if action == "close" else ()
            if preparation and action in ("close", "refund"):
                extra = (*extra, preparation.unconfirmed_head)
            if preparation and action in ("prepare", "admit"):
                preparation.unconfirmed_head = control if not archive or control == external else ""
            try:
                reply = self.client.eval(
                    script, 1, key, *args, *extra, selected.witness if selected else "", control, external, identity, event,
                )
            except RedisError:
                if admission and closing_run:
                    # 原预留和补偿都可能已送达。只中断同代保活，不得据此撤销并发报到的胜者。
                    self._retired_tip(closing_run.run_key, closing_run.generation, closing_run.token,
                                      closing_run.revision, interrupt=True)
                elif closure:
                    # 仅见证关闭失联且控制端另有停止依据时，才可留下离线撤销证据。
                    self._record_dispute(closure, offline=True)
                raise
            if closing_run and reply and _text(reply[0]) == "ok":
                # 只有直接后继能在补记前封住原位置。其余关闭也须先打断在途事务，不能等历史恢复。
                successor = len(reply) == 6 and _text(reply[2]) == control.removeprefix("!")
                if not successor or mode == "disputed":
                    publish_control(control, control)
            return reply

        def control_head() -> str:
            if authority:
                head = client.eval(_CONTROL_HEAD, len(control_keys), *control_keys, field, *authority)
                if head is None:
                    raise HistoryConflict("控制主库、执行资格或历史已改变")
                return _text(head)
            return _text(client.hget(self._counts, field) or "")

        def external_head() -> str:
            return archive.head(key, full=full) if archive else ""

        def publish_control(previous: str, current: str) -> None:
            if closing_run:
                result = _control_eval(
                    client, _CONTROL_HISTORY, 2, self._counts, closing_run.run_key, field, previous, current,
                    closing_run.revision, closing_run.token, interrupt=True,
                )
            else:
                result = client.eval(
                    _CONTROL_HISTORY, len(control_keys), *control_keys, field, previous, current, *authority,
                )
            if not result:
                raise HistoryConflict("控制库历史与见证变更不连续")

        def revoke_only(control: str, external: str, *, disputed: bool = False) -> None:
            if action != "close":
                return
            # 控制库可能先恢复封闭值。见证也要核实并保留原位关闭标记，不能先行推进。
            sealed = control.startswith("!")
            mode = "disputed" if disputed else "revoke-only"
            reply = None if sealed and disputed else evaluate(control, external, mode)
            if not reply:
                # 历史失联或断链、见证也无法确认时，只中断同一执行已查权的事务，不改写任何位置。
                if closing_run:
                    self._retired_tip(closing_run.run_key, closing_run.generation, closing_run.token,
                                      closing_run.revision, interrupt=True)
                return
            if disputed:
                return
            if _text(reply[0]) == "seal":
                parent, head = map(_text, reply[1:])
                if sealed or (control and control not in (parent, head)):
                    # 见证已留下关闭标记。保留封闭值或分叉位置，只中断本次执行已查权的事务。
                    publish_control(control, control)
                    return
                # HGET 失联时仍可按见证核实的直接前驱或本次位置做封闭 CAS，打断迟到的 EXEC。
                publish_control(control or parent, "!" + head)
                if control and control != head and external == head:
                    # 两端已跟上同一业务事件，且控制位置已封住。仍可关闭见证，留待历史恢复后补记。
                    evaluate("!" + head, head)
            elif closing_run and len(reply) == 6 and _text(reply[2]) == control:
                # 普通业务事件也可能已经放行过心跳。见证已关闭，历史恢复前先封直接前驱。
                publish_control(control, "!" + control)

        # 并发续租与业务推进可能读到不同时间的三份记录。只有明确未执行的查证请求可以重读。
        for _ in range(4):
            try:
                control = control_head()
            except RedisError:
                # 控制位置未知，库外仍可能证明首报只落后一步。两端都不可读时仍尝试撤销。
                if action == "close":
                    external = ""
                    try:
                        external = external_head()
                    finally:
                        revoke_only("", external)
                raise
            try:
                external = external_head()
            except (RecoveryRejectedError, RedisError) as exc:
                # 仅允许撤销已见过的同一位置。冷启动或只见过前驱时必须保留原事件。
                disputed = isinstance(exc, HistoryDisputed)
                known = action == "close" and not disputed and archive and archive.confirmed_tip(key, control)
                revoke_only(control, control if known else "", disputed=disputed)
                raise
            confirmed = mismatch[2] if mismatch and mismatch[:2] == (control, external) else ""
            closing = control.startswith("!")
            position = control.removeprefix("!")
            if closing and action != "close":
                if action == "supervise":
                    held, operation = self.client.hmget(key, "closing", "event")
                    if _text(held) == position and _text(operation or "").startswith("admit:"):
                        raise AdmissionPending("首报预留尚未完成关闭，本次续租未提交")
                return None
            result = evaluate(control, external, confirmed)
            if not result:
                if admission and closing_run:
                    # 关闭也可能已执行而重发只看到拒绝。打断同代已查权的事务，由它重新查证。
                    self._retired_tip(closing_run.run_key, closing_run.generation, closing_run.token,
                                      closing_run.revision, interrupt=True)
                return None
            status = _text(result[0])
            if status == "other-admission":
                # 只用于首报预留补偿。见证已确认是其他请求的预留，不能打断胜者的绑定或继续重试。
                return False
            if status == "changed":
                if action == "close":
                    mismatch = (control, external, _text(result[1]))
                elif (control, external) == (control_head(), external_head()):
                    return None
                continue
            if len(result) == 6:
                parent, operation, proof, head = map(_text, result[2:])
                # 首次预留已经执行，客户端重发只收到补记指示。由原请求补偿，不能再发一次预留。
                if status == "sync" and action == "prepare" and operation.startswith(event + ":"):
                    return None
                interrupted = status == "sync" and (result[1] or operation.startswith(("admit:", "accept:")))
                if interrupted:
                    if action == "supervise":
                        raise AdmissionPending("首报预留尚未确认，本次续租未提交")
                    if action != "close":
                        return None
                if closing:
                    # 封闭值只能补齐原事件，或发布以它为前驱的关闭。冲突也须按原身份撤销，
                    # 否则控制端一旦回放未封闭值，已通过查证的首报、续租和心跳仍能提交。
                    matches = position == head if interrupted else parent == position and operation.startswith("close:")
                    if not matches:
                        revoke_only(control, external)
                        raise HistoryConflict("待关闭的见证位置已改变，须对账")
                try:
                    if interrupted:
                        # 先封住控制位置。库外历史可能是最后一份缺失的证据，补齐后也不能短暂授权。
                        publish_control(control, "!" + head)
                        control = "!" + head
                    elif archive and closing_run and operation.startswith("close:"):
                        # 控制端可能已经恢复到关闭结果，只有库外历史仍在前驱。补记前先中断同代事务。
                        if position == parent:
                            publish_control(control, "!" + parent)
                            control, closing = "!" + parent, True
                        elif position == head:
                            publish_control(control, control)
                    if archive and not (interrupted and external == head):
                        archive.advance(key, parent, operation, proof, head)
                    if not interrupted:
                        publish_control(control if closing else parent, head)
                except HistoryConflict:
                    if status != "sync":
                        raise
                    # 此次尚未执行原请求，另一个调用可能已补齐这一条并继续推进。
                    continue
                except (RecoveryRejectedError, RedisError):
                    if status == "sync" and not interrupted:
                        revoke_only(control, external)
                    raise
            if status == "ok":
                # 透明重发补齐后只有原回执，没有新事件触发控制发布。仍须按原位置核实交付资格。
                if commit and len(result) == 2 and control_head() != control:
                    return None
                if action in ("check", "supervise", "verify", "held", "dispatch", "sealed", "admitting", "closed", "takeover"):
                    # 回复到达时，STOP 可能已关闭见证甚至重放了控制快照。
                    # 仅保活和常规查权可随并发业务推进重读，不能给已绑定的操作换凭据。
                    # 最后核对库外证据，覆盖读取两端 Redis 期间的登记失效或分叉。
                    # 这里只重做只读操作。即使链头未动，来源、持久性、预留或接管资格也可能已经改变。
                    if (control_head() != control or evaluate(control, external) != result
                            or external_head() != external):
                        if action in ("check", "supervise"):
                            continue
                        return None
                if action == "close":
                    position = _text(result[5]) if len(result) == 6 else control
                    return (bool(result[1]), position) if re.fullmatch("[0-9a-f]{40}", position) else None
                if action == "takeover":
                    return _text(result[1]), control
                if action == "closed":
                    return control
                if action in ("check", "supervise"):
                    # 控制脚本按这次实际查验的链头提交，不采纳预留补偿之前的迟到保活。
                    return ("admitted:" if _text(result[1]) == "admitted" else "") + control
                if action in commits or action == "prepare":
                    # 业务预留已在 Lua 中核对传入的旧游标。返回本次链头供同库业务脚本一起核销。
                    return _text(result[5])
                return result[1]
        revoke_only(control, external)
        raise RuntimeError("见证历史持续变化，未取得稳定的操作凭据")

    def at_position(
        self, generation: str, head: str, *, during_watch: Callable[[], None] | None = None,
    ) -> bool:
        """提交前检查仍是取得授权时的位置。控制前驱由提交脚本核对，不能借用已进入 MULTI 的连接。"""
        key = self.prefix + generation
        archive = self._history
        # 首次只读查询返回前，见证或库外登记可能已失效。只复验同一位置，不能换用后继授权。
        args = (_AT_COMMIT, 1, key, "", head, head if archive else "", archive.identity if archive else "", "final")

        def verify(client: Any) -> bool:
            if client.eval(*args) != 1:
                return False
            if during_watch:
                during_watch()
            return not archive or (archive.head(key) == head and client.eval(*args) == 1 and archive.head(key) == head)

        # 只比较首尾快照无法识别短暂失权后原值恢复。末次复验在同一监视区间内提交，
        # WATCH 中止不能重读并借用恢复后的链头。全程只占用一个见证连接。
        with recovery_pipeline(self.client, key) as pipe:
            watched = WatchedCommit.watch(pipe, key)
            if not verify(pipe):
                return False
            try:
                return watched.eval(pipe, *args) == 1
            except WatchedCommitAborted:
                return False

    def check_source(self, generation: str, business: Any, owner_key: str) -> RecoverySources:
        # 集群槽表可能已过期。带实际键查询，令旧主重定向，冻结和消费时再核对同一来源。
        selected = RecoverySources(
            RecoverySources.primary(self.client, self.prefix + generation),
            RecoverySources.primary(self._control, self._counts), RecoverySources.primary(business, owner_key),
        )
        source = selected.witness.partition(":")[0]
        peers = selected.control.partition(":")[0], selected.business.partition(":")[0]
        if source in peers:
            raise RecoveryRejectedError("接续见证须独立于控制和业务 Redis")
        if self._history:
            self._history.check_registry_source(source, *peers)
        return selected

    @staticmethod
    def _issued(previous: str) -> str:
        return "issued:" + _digest(previous) + ":"

    def current(
        self, generation: str, previous: str, parent: str | None, expected_authority: str,
        outstanding: str, revision: str | None, activated: bool, selected: RecoverySources,
    ) -> WitnessSnapshot:
        issued = self._issued(previous)
        result = self._execute(
            _CURRENT, self.prefix + generation, "freeze", expected_authority, uuid4().hex, issued,
            selected=selected,
        )
        if not result or len(result) != 7 or None in result:
            raise RecoveryRejectedError("库外见证缺失或过期")
        row = WitnessSnapshot(*map(_text, result))
        if (not re.fullmatch("[0-9a-f]{32}", row.authority) or not row.source
                or (expected_authority and row.authority != expected_authority)):
            raise RecoveryRejectedError("库外见证身份已改变")
        if outstanding and expected_authority:
            ticket = RecoveryCheckpoint.parse(outstanding)
            if ticket.cursor == row.expected_cursor and (
                (row.state == issued + outstanding and not row.revision and not row.pending)
                or ticket.previous_witness == row.digest
            ):
                return row
            raise RecoveryRejectedError("签发记录与见证历史不一致")
        if not expected_authority and row.state == issued and not row.revision and not row.cursor and not row.pending:
            return row
        # 不能把回退到已发布的见证当作已激活前序。未激活即退出时只接受实际发布的序号。
        if parent and revision and row.revision == revision:
            stage = "active:" if activated else "spent:"
            if row.state in (stage + parent, "closed:" + parent) or (activated and row.state == "admitted:" + parent):
                return row
        raise RecoveryRejectedError("控制与见证的许可或核销序号不一致，不能重新冻结")

    def issue(
        self, generation: str, previous: str, expected: WitnessSnapshot, token: str, selected: RecoverySources,
    ) -> None:
        if not self._execute(
            _CAS, self.prefix + generation, "issue", expected.authority, expected.state, expected.revision,
            expected.cursor, self._issued(previous) + token, "", expected.source, expected.pending,
            selected=selected,
        ):
            raise RecoveryRejectedError("冻结期间库外接续资格已改变")

    def _reserve(
        self, generation: str, token: str, before: str, after: str, prior: str, control_client: Any = None,
        *, selected: RecoverySources | None = None,
    ) -> Reservation | None:
        # 退还必须恢复上一阶段的序号，不能重新签发一份不同的发布凭据。
        key = self.prefix + generation
        ticket = RecoveryCheckpoint.parse(token)
        if not ticket.previous_witness:
            return None
        revision = uuid4().hex
        head = self._execute(
            _CAS, key, after.partition(":")[0], ticket.authority, before, prior, ticket.cursor, after, revision,
            # 消费与签发共用来源核验。消费时保存的身份、实际主库都须等于刚核实的来源，且无待核写入。
            *((selected.witness, "") if selected else ()),
            control_client=control_client, selected=selected,
        )
        if not head:
            return None

        def checked_head() -> str:
            if not self._execute(
                _HELD, key, "held", ticket.authority, after, revision, ticket.cursor, head,
                control_client=control_client, selected=selected,
            ):
                raise RecoveryRejectedError("核销后见证许可已改变")
            return head

        def refund(stopped: bool) -> None:
            # 激活预留期间已 STOP，回到原发布序号的关闭状态，绝不能短暂重开 spent。
            target = "closed:" + token if stopped else before
            if not self._execute(
                _CAS, key, "close-reservation" if stopped else "refund",
                ticket.authority, after, revision, ticket.cursor, target, prior, selected=selected,
            ) and not (stopped and self._execute(
                _HELD, key, "held", ticket.authority, target, prior, ticket.cursor, "",
            )):
                raise RecoveryRejectedError("未能确认接续许可已退还")

        return Reservation(revision, checked_head, refund)

    def consume(self, generation: str, previous: str, token: str, selected: RecoverySources) -> Reservation | None:
        return self._reserve(generation, token, self._issued(previous) + token, "spent:" + token, "", selected=selected)

    def activate(self, generation: str, token: str, prior: str, control_client: Any) -> Reservation | None:
        return self._reserve(generation, token, "spent:" + token, f"reserved:{token}:{prior}", prior, control_client)

    def takeover_position(self, generation: str, token: str, prior: str) -> str | None:
        ticket = RecoveryCheckpoint.parse(token)
        result = self._execute(
            _TAKEOVER, self.prefix + generation, "takeover", ticket.authority, token, prior, ticket.cursor,
        )
        if not result:
            raise RecoveryRejectedError("无法核实接管时的激活预留，须对账")
        status, head = result
        return head if status == "available" else None

    def confirm_activation(self, generation: str, token: str, prior: str, revision: str) -> str | None:
        """控制提交后才能开放 Worker。预留已被回收或回复迟到时不再放行。"""
        key = self.prefix + generation
        ticket = RecoveryCheckpoint.parse(token)
        active = "active:" + token
        head = self._execute(
            _CAS, key, "active", ticket.authority, f"reserved:{token}:{prior}", revision, ticket.cursor, active, revision,
        )
        if head and self._execute(_HELD, key, "held", ticket.authority, active, revision, ticket.cursor, head):
            return _text(head)
        return None

    def live(
        self, generation: str, token: str, revision: str, action: str, previous: str, issued: str,
        *, control_client: Any = None, reported: bool, run_key: str, control_source: str,
    ) -> str:
        ticket = RecoveryCheckpoint.parse(token)
        if action == "accepted":
            if not self._execute(
                _HELD, self.prefix + generation, "held", ticket.authority, "admitted:" + token, revision,
                ticket.cursor, previous, control_client=control_client,
            ):
                raise RecoveryRejectedError("首次报到完成前见证已失效")
            return previous
        key = self.prefix + generation
        attempt = "admit:" + uuid4().hex if action == "admit" else ""
        preparation = _Preparation() if action in ("prepare", "admit") else None

        def execute(operation: str, event: str = "") -> Any:
            if attempt and operation == "close":
                # 只能关闭本次首报或它查验的原激活，不能代替其他请求完成报到。
                return self._execute(
                    _CLOSE, key, operation, ticket.authority, "active:" + token, revision, "*",
                    "closed:" + token, "finishing:" + token, control_client=control_client, admission=attempt,
                    event=event, preparation=preparation,
                    closure=_Closure(run_key, generation, token, revision, activated=True),
                )
            return self._execute(
                _LIVE, key, operation, ticket.authority, "active:" + token, revision, "*",
                operation, ticket.cursor if attempt else previous, issued, int(reported),
                control_client=control_client, event=event, preparation=preparation,
                commit=_BusinessCommit(run_key, control_source, revision, token) if operation == "commit" else None,
            )

        def compensate() -> Any:
            # 见证暂缺可能表现为拒绝或传输失败。只重查同一补偿事件一次，不重发原预留。
            operation = "close" if attempt else "refund"
            event = operation + ":" + uuid4().hex
            try:
                result = execute(operation, event)
            except (RedisError, ReceiptUnconfirmed, HistoryUnavailable):
                result = execute(operation, event)
                # 单独退还仍须报告传输错误。失败预留的补偿完成后，由外层报告原预留错误。
                if not preparation or result is None:
                    raise
                return result
            return execute(operation, event) if result is None else result

        try:
            cursor = compensate() if action == "refund" else execute(action, attempt)
            if cursor is None:
                # 客户端重发之前可能已并发关闭。拒绝只能证明最后一次没有放行，
                # 仍要按原事件或待核序号补偿尚未派发的本次预留。
                raise RecoveryRejectedError("见证主库、激活许可或业务写入进度已改变")
        except (RedisError, RecoveryRejectedError, RuntimeError):
            if preparation:
                compensate()
            raise
        return _text(cursor)

    def close(self, generation: str, token: str, revision: str, activated: bool, run_key: str) -> tuple[bool, str]:
        """关闭匹配的执行，返回是否仍有在途预留和本次核实的控制位置。"""
        authority = RecoveryCheckpoint.parse(token).authority
        key = self.prefix + generation
        stage = ("active:" if activated else "spent:") + token
        closure = _Closure(run_key, generation, token, revision, activated)
        result = self._execute(
            _CLOSE, key, "close", authority, stage, revision, "*", "closed:" + token,
            "finishing:" + token if activated else stage, closure=closure,
        )
        if result is not None:
            return result
        if self._record_dispute(closure):
            raise RecoveryRejectedError("见证历史分歧，已保存独立撤销证据，须对账")
        raise RecoveryRejectedError("无法确认当前执行的独立见证已撤销")

    def _retired_tip(
        self, run_key: str, generation: str, token: str, revision: str, *, interrupt: bool = False,
    ) -> tuple[str, str, str] | None:
        result = _control_eval(
            self._control, _DISPUTED_CLOSE, 2, run_key, self._counts, generation, token, revision, int(interrupt),
            interrupt=interrupt,
        )
        if not result:
            return None
        parent, digest, evidence = map(_text, result)
        return parent, digest, evidence

    def _record_dispute(self, closure: _Closure, *, offline: bool = False) -> bool:
        if not self._history and not closure.activated:
            return False
        tip = self._retired_tip(
            closure.run_key, closure.generation, closure.token, closure.revision, interrupt=closure.activated,
        )
        if not tip or not self._history:
            return False
        self._history.dispute(self.prefix + closure.generation, *tip, offline=offline)
        return True

    def confirm_offline_exit(self, run_key: str, generation: str, token: str, revision: str) -> str:
        """只核实失联前同一位置的直接关闭，不能把它写回断链或恢复任何许可。"""
        tip = self._retired_tip(run_key, generation, token, revision)
        if not tip or not self._history:
            raise RecoveryRejectedError("断链撤销缺少当前控制记录")
        origin, digest, _ = tip
        key = self.prefix + generation
        self._history.confirm_offline(key, origin, digest)
        head, parent, event = (_text(v or "") for v in self.client.hmget(key, "head", "parent", "event"))
        if not head or parent != origin or not event.startswith("close:") or not event.endswith(":" + digest):
            raise RecoveryRejectedError("断链撤销未找到同一执行的直接关闭证据")
        authority = RecoveryCheckpoint.parse(token).authority
        identity = self._history.identity

        def check_closed() -> None:
            # 只看 head 无法识别同位置的主库变化、临时键或新挂起的写入。
            result = self.client.eval(
                _HELD, 1, key, authority, "closed:" + token, revision, "*", head, "", head, head, identity, "held",
            )
            if not result or _text(result[0]) != "ok":
                raise RecoveryRejectedError("断链撤销尚未确认关闭或仍有在途写入")

        check_closed()
        # 关闭回包可能晚于恢复或回退。复核同一条断链记录及关闭位置，控制脚本另验原始执行。
        self._history.confirm_offline(key, origin, digest)
        check_closed()
        return origin
