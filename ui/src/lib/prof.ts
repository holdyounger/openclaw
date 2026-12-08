/**
 * 宿主侧性能插桩（instrumentation，REQ-20261208-drag-resize）。
 * 临时测量用途：profSpan 包住目标函数，耗时写入 window.__OC_SPANS 环形缓冲；
 * 探针侧（CDP evaluate）读取，与插件侧 window.__ST_SPANS 同构。
 * 开关：localStorage["openclaw.prof.v1"] = '{"off":true}' 可全局关闭；默认开启（开销 ~µs 级）。
 */

type Span = { n: string; t0: number; t1: number };

const spans: Span[] = [];

declare global {
  interface Window {
    __OC_SPANS?: Span[];
    __OC_PROF_OFF?: boolean;
  }
}

let seq = 0;

function off(): boolean {
  if (window.__OC_PROF_OFF !== undefined) return window.__OC_PROF_OFF;
  try {
    window.__OC_PROF_OFF =
      JSON.parse(localStorage.getItem("openclaw.prof.v1") ?? "{}").off === true;
  } catch {
    window.__OC_PROF_OFF = false;
  }
  return window.__OC_PROF_OFF;
}

/** 包住同步函数体：耗时进环形缓冲（容量 6000） */
export function profSpan<T>(name: string, fn: () => T): T {
  if (off()) return fn();
  const t0 = performance.now();
  try {
    return fn();
  } finally {
    const t1 = performance.now();
    seq++;
    spans.push({ n: name, t0, t1 });
    if (spans.length > 6000) spans.splice(0, spans.length - 6000);
    window.__OC_SPANS = spans;
  }
}
