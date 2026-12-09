import { GatewayProtocolRequestError } from "@openclaw/gateway-client/browser";
import type { SessionSystemPromptReport } from "../../../src/config/sessions/session-system-prompt-report.js";
import { createChangeListeners } from "../../../src/shared/listeners.js";
import { gatewayPresentationScope } from "../app/gateway-presentation-scope.ts";
import type { ApplicationGateway } from "../app/gateway.ts";
import { createGatewayConnectionLifecycle } from "./gateway-connection-lifecycle.ts";
import { isRetryableGatewayReadError } from "./gateway-errors.ts";
import { canCallGatewayMethod } from "./gateway-methods.ts";
import { createGatewayRetryOwner } from "./gateway-retry.ts";
import { formatMissingOperatorReadScopeMessage } from "./permission-error.ts";
import { listen } from "./reactive/listener.ts";
import { areUiSessionKeysEquivalent } from "./sessions/session-key.ts";
import { promptCacheHitRate, requestSessionUsage } from "./sessions/usage.ts";

type SessionContextReportTarget = {
  sessionKey: string;
  agentId?: string;
  sessionId?: string;
  model?: string;
  provider?: string;
  used: number;
};
/** Lifetime spend for the bound session instance; the session row only carries the latest run. */
export type SessionCostTotal = {
  usd: number;
  /** Some usage is still being summarized or lacks a price: the total is a lower bound. */
  partial: boolean;
  /** Usage exists but none of it has a price; never present that as $0. */
  unpriced: boolean;
  /** Share of prompt tokens served from the provider cache; null when no prompt was billed. */
  cacheHitRate: number | null;
  /** Lifetime uncached input and output tokens; lower bounds while `partial`. */
  input: number;
  output: number;
};
type SessionContextReportSnapshot = {
  report: SessionSystemPromptReport | null;
  cost: SessionCostTotal | null;
  loading: boolean;
  failed: boolean;
  offline: boolean;
  blockedReason?: string;
};
type SessionContextReportOutcome = "ready" | "failed" | "offline" | "retired";

type Entry = {
  target: SessionContextReportTarget;
  snapshot: SessionContextReportSnapshot;
  resolved: boolean;
  retry: ReturnType<typeof createGatewayRetryOwner>;
  lastUsageLoad?: number;
  request?: { controller: AbortController; promise: Promise<SessionContextReportOutcome> };
};
/* perf（REQ-20261208-drag-resize 排查）：agent 流式输出期间 usageChanged 每批次触发 usage 报告重载，
   sessions.usage RPC（每会话 ~425KB sqlite 读）风暴会饱和页面主线程（实测 idle 4343ms/3s 长任务）。
   每键最小重载间隔；resolved 未决路径不受节流（完成语义不变）。 */
const USAGE_RELOAD_MIN_INTERVAL_MS = 15_000;
const stores = new WeakMap<ApplicationGateway, ReturnType<typeof createSessionContextReports>>();
/* perf（REQ-20261208-drag-resize 排查）：keyFor 每次响应对大 target 全量 JSON.stringify（CPU profile fz 6%+GC 连锁），
   响应式每秒重复读数十次。按 target 对象引用用 WeakMap 缓存键（target 短命对象，无泄漏）。 */
const keyForCache = new WeakMap<SessionContextReportTarget, string>();
const keyFor = (target: SessionContextReportTarget) => {
  const cached = keyForCache.get(target);
  if (cached !== undefined) return cached;
  const key = JSON.stringify([
    target.sessionKey.trim(),
    target.agentId,
    target.sessionId,
    target.model,
    target.provider,
  ]);
  keyForCache.set(target, key);
  return key;
};

function createSessionContextReports(gateway: ApplicationGateway) {
  const changes = createChangeListeners();
  const entries = new Map<string, Entry>();
  const watchers = new Map<object, { key: string; presented: boolean }>();
  const connection = createGatewayConnectionLifecycle(gateway.snapshot);
  let scope = gatewayPresentationScope(gateway).key;
  // Usage reads are registered but intentionally omitted from the advertised method catalog.
  const canRead = () =>
    canCallGatewayMethod(gateway.snapshot, "sessions.usage", "operator.read", {
      requireAdvertisement: false,
    });
  let readable = canRead();
  let unsubscribe: (() => void) | undefined;
  let stopVisibility: (() => void) | undefined;
  const visible = () => document.visibilityState !== "hidden";
  const empty = (): SessionContextReportSnapshot => ({
    report: null,
    cost: null,
    loading: canRead(),
    failed: false,
    offline: gateway.snapshot.phase !== "connected",
    ...(gateway.snapshot.phase === "connected" && !canRead()
      ? { blockedReason: formatMissingOperatorReadScopeMessage("the context breakdown") }
      : {}),
  });
  const demanded = (key: string) =>
    [...watchers.values()].some((watcher) => watcher.key === key && watcher.presented);
  const cancel = (entry: Entry) => {
    entry.request?.controller.abort();
    delete entry.request;
    entry.snapshot = { ...entry.snapshot, loading: false };
  };

  function load(key: string, entry: Entry): Promise<SessionContextReportOutcome> {
    if (entry.request) {
      return entry.request.promise;
    }
    const receipt = connection.capture();
    if (!receipt || !canRead() || !demanded(key) || !visible()) {
      return Promise.resolve<SessionContextReportOutcome>("retired");
    }
    entry.retry.cancel();
    const controller = new AbortController();
    const requestScope = scope;
    const current = () =>
      entry.request?.controller === controller &&
      entries.get(key) === entry &&
      demanded(key) &&
      connection.isCurrent(receipt) &&
      canRead() &&
      gatewayPresentationScope(gateway).key === requestScope;
    const target = entry.target;
    // Usage accepts the stored key and agent separately; raw and literal rows can coexist.
    const sessionKey = target.sessionKey.trim();
    // One whole-history read serves the context breakdown and the session's total cost.
    const promise = requestSessionUsage(
      receipt.client,
      {
        range: "all",
        timeZone: "utc",
        scope: "instance",
        agentId: target.agentId,
      },
      { key: sessionKey, includeContextWeight: true, signal: controller.signal },
    )
      .then((response): SessionContextReportOutcome => {
        if (!current() || entry.target.used !== target.used) {
          return "retired";
        }
        entry.retry.reset();
        const row = response.sessions.find((item) =>
          areUiSessionKeysEquivalent(item.key, sessionKey),
        );
        const sameInstance = !target.sessionId || row?.sessionId === target.sessionId;
        const usage = sameInstance ? row?.usage : undefined;
        const report = row?.contextWeight;
        const matches =
          report &&
          sameInstance &&
          (!target.sessionId || !report.sessionId || report.sessionId === target.sessionId) &&
          (!report.model || !target.model || report.model === target.model) &&
          (!report.provider || !target.provider || report.provider === target.provider);
        entry.snapshot = {
          report: matches ? report : null,
          cost: usage
            ? {
                usd: usage.totalCost,
                partial: Boolean(response.partial || row?.computing || usage.missingCostEntries),
                unpriced: usage.totalCost === 0 && usage.missingCostEntries > 0,
                // Unlike cost, a ratio of incomplete counters is no bound: withhold it.
                cacheHitRate: response.partial || row?.computing ? null : promptCacheHitRate(usage),
                input: usage.input,
                output: usage.output,
              }
            : null,
          loading: false,
          failed: false,
          offline: false,
        };
        entry.resolved = true;
        return "ready";
      })
      .catch((error: unknown): SessionContextReportOutcome => {
        if (!current()) {
          return "retired";
        }
        const transient = isRetryableGatewayReadError(error, "sessions.usage");
        entry.snapshot = {
          report: transient ? entry.snapshot.report : null,
          cost: transient ? entry.snapshot.cost : null,
          loading: false,
          failed: true,
          offline: false,
        };
        entry.resolved = true;
        if (transient) {
          entry.retry.schedule(
            () => {
              if (entries.get(key) === entry && demanded(key) && visible()) {
                void load(key, entry);
              }
            },
            error instanceof GatewayProtocolRequestError ? error.retryAfterMs : undefined,
          );
          if (!visible()) {
            entry.retry.pause();
          }
        } else {
          entry.retry.reset();
        }
        return "failed";
      })
      .finally(() => {
        if (entry.request?.controller !== controller) {
          return;
        }
        delete entry.request;
        if (!entry.resolved && entry.target.used !== target.used && demanded(key)) {
          void load(key, entry);
        } else {
          changes.publish();
        }
      });
    entry.request = { controller, promise };
    entry.resolved = false;
    entry.snapshot = { ...entry.snapshot, loading: true, failed: false, offline: false };
    changes.publish();
    return promise;
  }

  function connectionChanged() {
    const nextScope = gatewayPresentationScope(gateway).key;
    const changed = connection.transition(gateway.snapshot);
    const nextReadable = canRead();
    if (!changed && nextScope === scope && nextReadable === readable) {
      return;
    }
    readable = nextReadable;
    scope = nextScope;
    for (const entry of entries.values()) {
      cancel(entry);
      entry.retry.reset();
      entry.resolved = false;
      entry.snapshot = empty();
    }
    changes.publish();
    for (const [key, entry] of entries) {
      if (demanded(key)) {
        void load(key, entry);
      }
    }
  }

  function releaseUnused() {
    for (const [key, entry] of entries) {
      const retained = [...watchers.values()].some((watcher) => watcher.key === key);
      if (!retained || !demanded(key)) {
        cancel(entry);
        entry.retry.pause();
      }
      if (!retained) {
        entry.retry.cancel();
        entries.delete(key);
      }
    }
    if (watchers.size === 0) {
      unsubscribe?.();
      unsubscribe = undefined;
      stopVisibility?.();
      stopVisibility = undefined;
    }
  }

  function visibilityChanged() {
    for (const [key, entry] of entries) {
      if (!visible()) {
        cancel(entry);
        entry.retry.pause();
      } else if (demanded(key) && !entry.retry.resume() && !entry.resolved) {
        void load(key, entry);
      }
    }
    changes.publish();
  }

  return {
    subscribe: changes.subscribe,
    get(target: SessionContextReportTarget): SessionContextReportSnapshot {
      return entries.get(keyFor(target))?.snapshot ?? empty();
    },
    watch(owner: object, target: SessionContextReportTarget, presented = true) {
      if (!unsubscribe) {
        connectionChanged();
        unsubscribe = gateway.subscribe(connectionChanged);
        stopVisibility = listen(document, "visibilitychange", visibilityChanged);
      }
      const key = keyFor(target);
      watchers.set(owner, { key, presented });
      let entry = entries.get(key);
      if (!entry) {
        entry = {
          target: { ...target },
          snapshot: empty(),
          resolved: false,
          retry: createGatewayRetryOwner(),
        };
        entries.set(key, entry);
      }
      const usageChanged = presented && entry.target.used !== target.used;
      const nowMs = Date.now();
      const usageLoadThrottled =
        usageChanged &&
        typeof entry.lastUsageLoad === "number" &&
        nowMs - entry.lastUsageLoad < USAGE_RELOAD_MIN_INTERVAL_MS;
      if (usageChanged) {
        entry.target = { ...target };
        if (!usageLoadThrottled) entry.lastUsageLoad = nowMs;
        entry.resolved = false;
      }
      releaseUnused();
      if (presented && visible()) {
        if (!entry.retry.resume() && ((usageChanged && !usageLoadThrottled) || !entry.resolved)) {
          void load(key, entry);
        }
      }
      changes.publish();
    },
    unwatch(owner: object) {
      if (!watchers.delete(owner)) {
        return;
      }
      releaseUnused();
      changes.publish();
    },
    refresh(target: SessionContextReportTarget) {
      const key = keyFor(target);
      const entry = entries.get(key);
      if (entry && demanded(key) && visible() && !connection.capture()) {
        return Promise.resolve<SessionContextReportOutcome>("offline");
      }
      return entry ? load(key, entry) : Promise.resolve<SessionContextReportOutcome>("retired");
    },
  };
}

/** A retained pane and its composer popover share one scoped read and accepted result. */
export function sessionContextReportsForGateway(gateway: ApplicationGateway) {
  let store = stores.get(gateway);
  if (!store) {
    store = createSessionContextReports(gateway);
    stores.set(gateway, store);
  }
  return store;
}
