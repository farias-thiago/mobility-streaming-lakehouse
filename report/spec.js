/* Pages of the Stream Reliability report over the embedded datasets.
 *   anom    one row per injected anomaly: month, kind, size, borough, zone, detected by each method, seasonal delay
 *   inc     one row per incident a method flagged (consecutive alert windows): method, month, kind, borough, true?
 *   demand  pickups per hour and borough (silver), with the seasonal detector's spike and drop windows
 *   late    too-late events by how far behind they were;  dlq  rejected events by contract rule
 *   load    one row per load-test step
 * Precision comes from incidents, recall from anomalies, so F1 is exact for any filter. build_report.py runs this
 * file in Node and checks the default view against the evaluation in mobility_lakehouse.anomaly. */
function makeSpec(DATA, E) {
  const { sum, count, ratio, groupBy, fmt } = E;
  const S = DATA.static;
  const METHODS = [
    { id: "seasonal", label: "Seasonal (in the stream)", color: "ai" },
    { id: "static", label: "Static band", color: "mutedbar" },
    { id: "rolling", label: "Rolling z-score", color: "faint" },
  ];
  const SIZES = ["<50%", "50–100%", "≥100%"];
  const MONTHS = { "2026-09": "September (tuning)", "2026-10": "October (holdout)" };
  const KINDS = { spike: "Spike", drop: "Drop" };

  const recall = (rs, m) => ratio(sum(rs, (r) => r[m]), rs.length);
  const precision = (incs, m) => {
    const mine = incs.filter((r) => r.method === m);
    return ratio(sum(mine, (r) => r.tp), mine.length);
  };
  const f1 = (p, r) => (p == null || r == null || p + r === 0 ? null : (2 * p * r) / (p + r));
  const median = (xs) => {
    const v = xs.filter((x) => x != null).sort((a, b) => a - b);
    if (!v.length) return null;
    const h = Math.floor(v.length / 2);
    return v.length % 2 ? v[h] : (v[h - 1] + v[h]) / 2;
  };
  const scores = (get) => {
    const a = get("anom"), i = get("inc");
    return Object.fromEntries(METHODS.map(({ id }) => {
      const p = precision(i, id), r = recall(a, id);
      return [id, { p, r, f1: f1(p, r) }];
    }));
  };

  const anomFilters = [
    { id: "month", label: "Month", col: "month", datasets: ["anom", "inc", "demand"], single: true, default: ["2026-10"],
      values: Object.keys(MONTHS), labels: MONTHS },
    { id: "kind", label: "Kind", col: "kind", datasets: ["anom", "inc"], values: ["spike", "drop"], labels: KINDS },
    { id: "size", label: "Size", col: "size", datasets: ["anom"], values: SIZES },
    { id: "borough", label: "Borough", col: "borough", datasets: ["anom", "inc", "demand"], values: S.boroughs },
  ];

  const anomalies = {
    filters: anomFilters,
    kpis: [
      {
        id: "k_f1", title: "F1 · seasonal detector",
        compute(get) {
          const s = scores(get), best = Math.max(s.static.f1 || 0, s.rolling.f1 || 0);
          return { raw: { seasonal: s.seasonal.f1, static: s.static.f1, rolling: s.rolling.f1 }, value: fmt.pct(s.seasonal.f1),
                   delta: `${fmt.pts(s.seasonal.f1, best)} vs best baseline`, tone: s.seasonal.f1 > best ? "good" : "warn",
                   note: `Static band ${fmt.pct(s.static.f1)} · Rolling z-score ${fmt.pct(s.rolling.f1)}` };
        },
      },
      {
        id: "k_recall", title: "Anomalies caught",
        compute(get) {
          const a = get("anom"), s = scores(get);
          return { raw: { seasonal: s.seasonal.r }, value: fmt.pct(s.seasonal.r),
                   delta: `${fmt.int(sum(a, (r) => r.seasonal))} of ${fmt.int(a.length)} injected`, tone: "good",
                   note: `Static ${fmt.pct(s.static.r)} · Rolling ${fmt.pct(s.rolling.r)}` };
        },
      },
      {
        id: "k_precision", title: "Alerts that are real anomalies",
        compute(get) {
          const s = scores(get), mine = get("inc").filter((r) => r.method === "seasonal");
          return { raw: { seasonal: s.seasonal.p }, value: fmt.pct(s.seasonal.p),
                   delta: `${fmt.int(sum(mine, (r) => r.tp))} of ${fmt.int(mine.length)} incidents`, tone: "good",
                   note: `Static ${fmt.pct(s.static.p)} · Rolling ${fmt.pct(s.rolling.p)}` };
        },
      },
      {
        id: "k_delay", title: "Median time to alert",
        compute(get) {
          const d = median(get("anom").map((r) => r.delay));
          return { raw: { seasonal: d }, value: d == null ? "—" : `${d} min`, delta: "after the anomaly starts, event time",
                   tone: "good", note: "A 1-hour window that slides every 15 min: 15 min is the floor" };
        },
      },
    ],
    charts: [
      {
        id: "c_methods", kind: "column",
        build(get) {
          const s = scores(get);
          return { categories: ["Precision", "Recall", "F1"], fmt: fmt.pct, max: 1, labels: true,
                   series: METHODS.map((m) => ({ name: m.label, color: m.color, data: [s[m.id].p, s[m.id].r, s[m.id].f1] })) };
        },
      },
      {
        id: "c_size", kind: "column", cross: "size",
        build(get) {
          const a = get("anom");
          return { categories: SIZES, fmt: fmt.pct, max: 1,
                   tooltipExtra: (k) => `${fmt.int(count(a, (r) => r.size === k))} anomalies of this size`,
                   series: METHODS.map((m) => ({ name: m.label, color: m.color,
                     data: SIZES.map((k) => recall(a.filter((r) => r.size === k), m.id)) })) };
        },
      },
      {
        id: "c_kind", kind: "column", cross: "kind",
        build(get) {
          const a = get("anom"), kinds = ["spike", "drop"];
          return { categories: kinds, catLabel: (k) => KINDS[k], fmt: fmt.pct, max: 1,
                   tooltipExtra: (k) => `${fmt.int(count(a, (r) => r.kind === k))} injected`,
                   series: METHODS.map((m) => ({ name: m.label, color: m.color,
                     data: kinds.map((k) => recall(a.filter((r) => r.kind === k), m.id)) })) };
        },
      },
      {
        id: "c_borough", kind: "hbar", cross: "borough",
        build(get) {
          const g = groupBy(get("anom"), "borough", { n: (rs) => rs.length, hit: (rs) => sum(rs, (r) => r.seasonal) })
            .sort((x, y) => y.n - x.n);
          return { categories: g.map((x) => x.key), fmt: fmt.int,
                   tooltipExtra: (k) => { const x = g.find((y) => y.key === k); return `${fmt.pct(ratio(x.hit, x.n))} caught by the seasonal detector`; },
                   series: [{ name: "Injected", color: "mutedbar", data: g.map((x) => x.n) },
                            { name: "Caught (seasonal)", color: "ai", data: g.map((x) => x.hit) }] };
        },
      },
      {
        id: "c_demand", kind: "line",
        build(get) {
          const g = groupBy(get("demand"), "hour", { p: (rs) => sum(rs, (r) => r.pickups), s: (rs) => sum(rs, (r) => r.spikes),
                                                     d: (rs) => sum(rs, (r) => r.drops) })
            .sort((x, y) => (x.key < y.key ? -1 : 1));
          return { categories: g.map((x) => x.key), catLabel: (h) => `${h.slice(5, 10)} ${h.slice(11, 13)}h`, fmt: fmt.int,
                   tooltipExtra: (h) => { const x = g.find((y) => y.key === h);
                     return x.s || x.d ? `seasonal alerts in this hour: ${x.s} spike, ${x.d} drop windows` : "no alert"; },
                   series: [{ name: "Pickups", color: "data", data: g.map((x) => x.p) }] };
        },
      },
    ],
    blocks: [
      {
        id: "b_missed",
        render(get) {
          const missed = get("anom").filter((r) => !r.seasonal).sort((x, y) => y.sizev - x.sizev).slice(0, 8);
          if (!missed.length) return "<p>Every anomaly in this selection was caught.</p>";
          const rows = missed.map((r) => `<tr><td>${r.zone}</td><td>${r.borough}</td><td>${KINDS[r.kind]}</td><td>${r.hour}</td>
            <td>${fmt.int(r.base)}</td><td>${r.delta > 0 ? "+" : ""}${fmt.int(r.delta)} (${fmt.pct(r.sizev, 0)})</td>
            <td>${r.static ? "yes" : "no"}</td><td>${r.rolling ? "yes" : "no"}</td></tr>`).join("");
          return `<div class="tablewrap"><table><thead><tr><th>Zone</th><th>Borough</th><th>Kind</th><th>Hour</th>
            <th>Usual pickups</th><th>Injected change</th><th>Static caught</th><th>Rolling caught</th></tr></thead><tbody>${rows}</tbody></table></div>`;
        },
      },
    ],
  };

  const correctness = {
    filters: [{ id: "etype", label: "Event type", col: "event_type", datasets: ["late"], values: ["TRIP_STARTED", "TRIP_ENDED"],
                labels: { TRIP_STARTED: "Trip started", TRIP_ENDED: "Trip ended" } }],
    kpis: [],
    charts: [
      {
        id: "c_late", kind: "column",
        build(get) {
          const g = groupBy(get("late"), "bucket", { n: (rs) => sum(rs, (r) => r.n) }).sort((x, y) => x.key - y.key);
          return { categories: g.map((x) => x.key), catLabel: (b) => S.late_labels[b], fmt: fmt.int, labels: true,
                   series: [{ name: "Too-late events", color: "warn", data: g.map((x) => x.n) }] };
        },
      },
      {
        id: "c_dlq", kind: "hbar",
        build(get) {
          const g = get("dlq").slice().sort((x, y) => y.n - x.n);
          return { categories: g.map((x) => x.rule), fmt: fmt.int, labels: true,
                   tooltipExtra: () => "also in bronze.trip_events_rejected, with the same counts",
                   series: [{ name: "Dead-letter events", color: "bad", data: g.map((x) => x.n) }] };
        },
      },
    ],
    blocks: [],
  };

  const loadRows = (get) => get("load").slice().sort((x, y) => x.rate - y.rate);
  // label each step with the rate the producer actually reached (the 80k/s step topped out near 41k/s)
  const rateLabel = (get) => {
    const sent = Object.fromEntries(get("load").map((x) => [x.rate, x.sent]));
    return (r) => `${Math.round(sent[r] / 1000)}k/s${sent[r] < r * 0.9 ? " (max)" : ""}`;
  };
  const performance = {
    filters: [],
    kpis: [],
    charts: [
      {
        id: "c_fresh", kind: "column",
        build(get) {
          const L = loadRows(get);
          return { categories: L.map((x) => x.rate), catLabel: rateLabel(get), fmt: (v) => (v == null ? "—" : `${v.toFixed(0)} s`),
                   tooltipExtra: (r) => (r >= 40000 ? "above what the stack sustains: the backlog grows" : "sustained"),
                   series: [{ name: "p50", color: "faint", data: L.map((x) => x.p50) },
                            { name: "p95", color: "data", data: L.map((x) => x.p95) },
                            { name: "p99", color: "warn", data: L.map((x) => x.p99) }] };
        },
      },
      {
        id: "c_backlog", kind: "column",
        build(get) {
          const L = loadRows(get);
          return { categories: L.map((x) => x.rate), catLabel: rateLabel(get), fmt: fmt.compact, labels: true,
                   series: [{ name: "Peak backlog (records)", color: "data", data: L.map((x) => x.lag) }] };
        },
      },
    ],
    blocks: [],
  };

  return { pages: { anomalies, correctness, performance } };
}
if (typeof module !== "undefined") module.exports = { makeSpec };
