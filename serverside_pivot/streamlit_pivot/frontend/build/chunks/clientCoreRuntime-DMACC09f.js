class S extends Error {
  constructor(n, i = !0) {
    super(`emitter does not support: ${n}`), this.fallbackAllowed = i, this.name = "EmitterUnsupported";
  }
}
const b = "__depth", Ee = /* @__PURE__ */ new Set(["contains", "not_contains", "starts_with", "ends_with"]), we = /* @__PURE__ */ new Set(["=", "!=", ...Ee]), pe = /* @__PURE__ */ new Set(["=", "!=", ">", ">=", "<", "<="]), Ae = /* @__PURE__ */ new Set(["integer", "floating", "decimal"]);
function d(e) {
  return `"${String(e).replace(/"/g, '""')}"`;
}
function V(e, n) {
  return `__c${e}__${n}`;
}
function Le(e) {
  const n = e.measures.map((t) => t.alias), i = (e.derived || []).map((t) => t.alias), o = [];
  return (e.columnMembers || []).forEach((t, s) => e.measures.forEach((a) => o.push(V(s, a.alias)))), [...n, ...i, ...o];
}
function Te(e) {
  const n = [];
  return (e.columnMembers || []).forEach((i, o) => e.measures.forEach((t) => n.push(V(o, t.alias)))), [...e.measures.map((i) => i.alias), ...n];
}
function v(e, n) {
  if (e == null) return "NULL";
  if (typeof e == "boolean") return e ? "TRUE" : "FALSE";
  if (typeof e == "number") {
    if (!Number.isFinite(e)) throw new S(`non-finite number ${e}`);
    return n && n.family === "decimal" ? `CAST('${e}' AS ${n.sqlType})` : String(e);
  }
  if (typeof e == "bigint") return e.toString();
  if (typeof e == "string") {
    const i = `'${e.replace(/'/g, "''")}'`;
    return n && Ae.has(n.family) ? `CAST(${i} AS ${n.sqlType})` : i;
  }
  throw new S(`literal ${JSON.stringify(e)}`);
}
function F(e, n) {
  return e == null ? `CAST(NULL AS ${n.sqlType})` : `CAST(${v(e, n)} AS ${n.sqlType})`;
}
function J(e, n) {
  if ("conditions" in e) {
    const $ = String(e.op).toLowerCase();
    if ($ !== "and" && $ !== "or") throw new S(`filter group operator ${e.op}`);
    const r = (e.conditions || []).map((h) => J(h, n));
    if (r.length === 0) throw new S("empty filter group");
    return `(${r.join($ === "and" ? " AND " : " OR ")})`;
  }
  const i = String(e.field), o = n[i];
  if (!o) throw new S(`unknown column ${i}`);
  const t = d(i), s = String(e.op), a = e.caseSensitive !== !1, c = e.value;
  if (Ee.has(s)) {
    if (typeof c != "string") throw new S(`${s} needs a string`);
    const $ = a ? t : `lower(${t})`, r = v(a ? c : c.toLowerCase(), void 0), h = {
      contains: `contains(${$}, ${r})`,
      not_contains: `NOT contains(${$}, ${r})`,
      starts_with: `starts_with(${$}, ${r})`,
      ends_with: `ends_with(${$}, ${r})`
    }[s];
    return `(${t} IS NOT NULL AND COALESCE(${h}, FALSE))`;
  }
  if (s === "between") {
    const [$, r] = Array.isArray(c) ? c : [];
    return $ == null || r === null || r === void 0 ? "FALSE" : `(${t} IS NOT NULL AND ${t} >= ${v($, o)} AND ${t} <= ${v(r, o)})`;
  }
  if (pe.has(s))
    return c == null ? "FALSE" : !a && we.has(s) && typeof c == "string" && o.family === "string" ? `(${t} IS NOT NULL AND lower(${t}) ${s} ${v(c.toLowerCase(), void 0)})` : `(${t} IS NOT NULL AND ${t} ${s} ${v(c, o)})`;
  if (s === "in" || s === "not_in") {
    const $ = Array.isArray(c) ? c : [c], r = $.filter((p) => p != null), h = r.length !== $.length, w = r.map((p) => v(p, o)).join(", ");
    if (s === "in") {
      const p = r.length ? `${t} IN (${w})` : "FALSE";
      return h ? `(${p} OR ${t} IS NULL)` : `(${p})`;
    }
    if (!r.length) return h ? `(${t} IS NOT NULL)` : "TRUE";
    const N = `COALESCE(${t} NOT IN (${w}), FALSE)`;
    return h ? `(${N} AND ${t} IS NOT NULL)` : `(${N} OR ${t} IS NULL)`;
  }
  if (s === "is_empty" || s === "is_not_empty") {
    const $ = n[e.field], r = $ && $.family === "string" ? `(${t} IS NULL OR trim(${t}) = '')` : `(${t} IS NULL)`;
    return s === "is_empty" ? r : `(NOT ${r})`;
  }
  if (s === "is_null") return `(${t} IS NULL)`;
  if (s === "is_not_null") return `(${t} IS NOT NULL)`;
  throw new S(`operator ${s}`);
}
function le(e, n, i) {
  const o = (a) => n ? `CASE WHEN ${n} THEN ${d(a)} END` : d(a);
  if (!e.field) {
    if (e.agg !== "count") throw new S(`${e.agg} without a field`);
    return n ? `COUNT(CASE WHEN ${n} THEN 1 END)` : "COUNT(*)";
  }
  const t = o(e.field), s = `CAST(${t} AS DOUBLE)`;
  switch (e.agg) {
    // Typed as Ibis types it: an integer sum is BIGINT (DuckDB would widen it to HUGEINT).
    case "sum":
      return i[e.field] && i[e.field].family === "integer" ? `CAST(SUM(${t}) AS BIGINT)` : `SUM(${t})`;
    case "count":
      return `COUNT(${t})`;
    case "avg":
      return `AVG(${t})`;
    case "min":
      return `MIN(${t})`;
    case "max":
      return `MAX(${t})`;
    case "count_distinct":
      return `COUNT(DISTINCT ${t})`;
    case "median":
      return `QUANTILE_CONT(${s}, 0.5)`;
    case "stddev":
      return `STDDEV_SAMP(${s})`;
    case "variance":
      return `VAR_SAMP(${s})`;
    case "percentile":
      if (typeof e.q != "number") throw new S("percentile without q");
      return `QUANTILE_CONT(${s}, ${e.q})`;
    case "weighted_avg": {
      if (!e.weight) throw new S("weighted_avg without a weight");
      const a = o(e.weight), c = `(${t}) IS NOT NULL AND (${a}) IS NOT NULL`, $ = `SUM(CASE WHEN ${c} THEN CAST(${t} AS DOUBLE) * CAST(${a} AS DOUBLE) END)`, r = `SUM(CASE WHEN ${c} THEN CAST(${a} AS DOUBLE) END)`;
      return `CASE WHEN COALESCE(${r}, 0) = 0 THEN NULL ELSE ${$} / ${r} END`;
    }
    case "first":
    case "last": {
      if (!e.orderBy) throw new S(`${e.agg} without an order field`);
      const a = o(e.orderBy);
      return `${e.agg.toUpperCase()}(${t} ORDER BY ${a} ASC, ${t} ASC) FILTER (WHERE (${t}) IS NOT NULL AND (${a}) IS NOT NULL)`;
    }
    case "array_agg": {
      if (!e.orderBy) return `ARRAY_AGG(${t} ORDER BY ${t} ASC) FILTER (WHERE (${t}) IS NOT NULL)`;
      const a = o(e.orderBy);
      return `ARRAY_AGG(${t} ORDER BY ${a} ASC, ${t} ASC) FILTER (WHERE (${t}) IS NOT NULL AND (${a}) IS NOT NULL)`;
    }
    default:
      throw new S(`aggregation ${e.agg}`);
  }
}
function me(e, n, i) {
  return e.map((o, t) => n[t] === null || n[t] === void 0 ? `${d(o)} IS NULL` : `${d(o)} IS NOT DISTINCT FROM ${F(n[t], i[o])}`).join(" AND ");
}
function q(e, n, i, o, t, s = null) {
  const a = ($) => q(e, $, i, o, t, s), c = n.args;
  switch (n.op) {
    case "null":
      return "CAST(NULL AS DOUBLE)";
    case "num":
      return `CAST(${Number(c[0])} AS DOUBLE)`;
    case "ref": {
      const $ = e.measures.find((r) => r.alias === c[0]);
      if (!$) throw new S(`formula over unknown measure ${String(c[0])}`);
      return `CAST(${K(e, $, i, o, t, s)} AS DOUBLE)`;
    }
    case "round":
      return `ROUND(${a(c[0])}, ${Number(c[1])})`;
    case "pow": {
      const $ = Number(c[1]);
      let r = a(c[0]);
      return Number.isInteger($) || (r = `(CASE WHEN ${r} < 0 THEN NULL ELSE ${r} END)`), $ < 0 && (r = `(CASE WHEN ${r} = 0 THEN NULL ELSE ${r} END)`), `POWER(${r}, CAST(${$} AS DOUBLE))`;
    }
    case "+":
    case "-":
    case "*":
      return `(${a(c[0])} ${n.op} ${a(c[1])})`;
    case "/":
      return `(CASE WHEN ${a(c[1])} = 0 THEN NULL ELSE ${a(c[0])} / ${a(c[1])} END)`;
    case "neg":
      return `(-${a(c[0])})`;
    case "abs":
      return `ABS(${a(c[0])})`;
    case "ceil":
      return `CEIL(${a(c[0])})`;
    case "floor":
      return `FLOOR(${a(c[0])})`;
    case "trunc":
      return `TRUNC(${a(c[0])})`;
    case "min":
    case "max": {
      const $ = c.map(a);
      return `(CASE WHEN ${$.map((r) => `${r} IS NULL`).join(" OR ")} THEN NULL ELSE ${n.op === "min" ? "LEAST" : "GREATEST"}(${$.join(", ")}) END)`;
    }
    default:
      throw new S(`formula operator ${n.op}`);
  }
}
function K(e, n, i, o, t, s = null) {
  if (n.agg === "formula") {
    const f = q(e, n.expr, i, o, t, s);
    return `(CASE WHEN isnan(${f}) OR isinf(${f}) THEN NULL ELSE ${f} END)`;
  }
  if (n.agg !== "member") return le(n, i, o);
  const a = e.unpivot;
  if (!a) throw new S("member aggregation without a measure axis");
  const $ = a.members.some((f) => f.agg === "array_agg") ? `${o[a.value].sqlType}[]` : o[a.value].sqlType, r = (e.columns || []).indexOf(a.label), h = s !== null && r >= 0 ? s[r] : void 0;
  if (h !== void 0 && (t = [...t, a.label]), !t.includes(a.label)) return `MIN(CAST(NULL AS ${$}))`;
  const w = { family: "string", sqlType: "VARCHAR" }, N = h === void 0 ? a.members : a.members.filter((f) => f.label === h);
  if (h !== void 0 && !N.length) return `MIN(CAST(NULL AS ${$}))`;
  const p = N.map((f) => {
    const g = `${d(a.label)} = ${F(f.label, w)}`, C = {
      alias: f.label,
      agg: String(f.agg),
      field: f.field,
      weight: f.weight,
      q: f.q,
      orderBy: f.orderBy
    }, O = i ? `(${g}) AND (${i})` : g;
    if (f.agg === "formula") {
      const A = q(e, f.expr, O, o, t, s);
      return [g, `CAST((CASE WHEN isnan(${A}) OR isinf(${A}) THEN NULL ELSE ${A} END) AS ${$})`];
    }
    return [g, `CAST(${le(C, O, o)} AS ${$})`];
  });
  return h !== void 0 ? p[0][1] : `CASE ${p.map(([f, g]) => `WHEN BOOL_OR(${f}) THEN ${g}`).join(" ")} ELSE CAST(NULL AS ${$}) END`;
}
const B = "[\\t\\n\\f\\r ]*", ce = `^${B}([0-9]+(?:\\.[0-9]+)?)${B}([A-Za-z])${B}$`, Oe = `^${B}([0-9]{4})-([0-9]{2})-([0-9]{2})${B}$`, $e = `^${B}([A-Za-z]+)[\\t\\n\\f\\r ]+([0-9]{4})${B}$`, ye = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
function Ce(e) {
  const n = (p, f) => `NULLIF(regexp_extract(${e}, '${p}', ${f}), '')`, i = `CAST(${n(ce, 1)} AS DOUBLE)`, t = `CASE ${`lower(${n(ce, 2)})`} WHEN 'd' THEN 1.0 WHEN 'w' THEN 7.0 WHEN 'm' THEN 30.4375 WHEN 'y' THEN 365.25 END`, [s, a, c] = [1, 2, 3].map((p) => `CAST(${n(Oe, p)} AS DOUBLE)`), $ = `((${s} - 1970.0) * 365.25 + (${a} - 1.0) * 30.4375 + ${c})`, r = `CAST(${n($e, 2)} AS DOUBLE)`, w = `CASE ${`substr(lower(${n($e, 1)}), 1, 3)`} ${ye.map((p, f) => `WHEN '${p}' THEN ${f + 1}.0`).join(" ")} END`, N = `((${r} - 1970.0) * 365.25 + (${w} - 1.0) * 30.4375)`;
  return `CAST(CASE WHEN ${i} IS NOT NULL AND (${t}) IS NOT NULL THEN ${i} * (${t}) WHEN ${s} IS NOT NULL THEN ${$} WHEN ${N} IS NOT NULL THEN ${N} END AS DOUBLE)`;
}
function fe(e, n, i, o) {
  const t = e.measures.filter((s) => !i || i.has(s.alias)).map((s) => `${K(e, s, null, n, o)} AS ${d(s.alias)}`);
  return i || (e.columnMembers || []).forEach((s, a) => {
    const c = me(e.columns || [], s, n);
    e.measures.forEach(($) => t.push(
      // a cell fixes its column members (REQ-DIM-006)
      `${K(e, $, c, n, o, s)} AS ${d(V(a, $.alias))}`
    ));
  }), t;
}
function ue(e) {
  return JSON.stringify(e);
}
function be(e) {
  if (e.subtotals === "none")
    return [.../* @__PURE__ */ new Set([0, e.rows.length])].map((t) => ({ depth: t, keys: e.rows.slice(0, t), visibleParents: null }));
  const n = e.expanded === void 0 || e.expanded === null ? null : e.expanded.map((t) => [...t]), i = n ? new Set(n.map(ue)) : null, o = [];
  for (let t = 0; t <= e.rows.length; t++) {
    let s = null;
    n && t > 1 && (s = n.filter((a) => a.length === t - 1 && Array.from({ length: t - 2 }, (c, $) => $ + 1).every((c) => i.has(ue(a.slice(0, c))))), s.length === 0) || o.push({ depth: t, keys: e.rows.slice(0, t), visibleParents: s });
  }
  return o;
}
function G(e, n, i, o) {
  return i.map((t, s) => `${e}.${d(t)} IS NOT DISTINCT FROM ${n}.${d(i[s])}`).join(" AND ");
}
function de(e, n) {
  return e == null ? n ? "UNBOUNDED PRECEDING" : "UNBOUNDED FOLLOWING" : e === 0 ? "CURRENT ROW" : e < 0 ? `${-e} PRECEDING` : `${e} FOLLOWING`;
}
function he(e, n) {
  const i = { ...n.columns }, o = [];
  let t = d(n.table);
  (e.categories || []).forEach((c, $) => {
    if (i[c.name]) throw new S(`category ${c.name} collides with a column`);
    const r = [...c.rules.map((f) => f.label), c.fallback];
    let h;
    if (r.every((f) => typeof f == "string")) h = { family: "string", sqlType: "VARCHAR" };
    else if (r.every((f) => typeof f == "number" && Number.isInteger(f))) h = { family: "integer", sqlType: "BIGINT" };
    else if (r.every((f) => typeof f == "number")) h = { family: "floating", sqlType: "DOUBLE" };
    else throw new S(`category ${c.name} mixes label types`);
    const w = c.rules.map((f) => `WHEN ${J(f.when, i)} THEN ${F(f.label, h)}`), N = w.length ? `CASE ${w.join(" ")} ELSE ${F(c.fallback, h)} END` : F(c.fallback, h), p = `__cat${$}`;
    o.push(`${p} AS (SELECT *, ${N} AS ${d(c.name)} FROM ${t})`), t = p, i[c.name] = h;
  });
  const s = e.unpivot;
  if (s) {
    const c = [s.label, s.value, s.key];
    if (new Set(c).size !== 3 || c.some((f) => !f || i[f]))
      throw new S("measure axis columns collide with a column");
    const $ = s.members.filter((f) => f.field !== null && f.field !== void 0);
    $.forEach((f) => {
      if (!i[f.field]) throw new S(`unknown column ${f.field}`);
    });
    const r = new Set($.map((f) => i[f.field].family)), w = [...r].every((f) => f === "integer" || f === "floating" || f === "decimal") ? { family: "floating", sqlType: "DOUBLE" } : r.size === 1 ? i[$[0].field] : { family: "string", sqlType: "VARCHAR" }, N = { family: "string", sqlType: "VARCHAR" }, p = s.members.map((f) => {
      const g = f.field === null || f.field === void 0, C = g ? `CAST(NULL AS ${w.sqlType})` : `CAST(${d(f.field)} AS ${w.sqlType})`, O = s.dropNulls && !g ? ` WHERE ${d(f.field)} IS NOT NULL` : "";
      return `SELECT *, ${F(f.label, N)} AS ${d(s.label)}, ${C} AS ${d(s.value)}, CAST(${f.order} AS BIGINT) AS ${d(s.key)} FROM ${t}${O}`;
    });
    o.push(`__axis AS (${p.join(" UNION ALL ")})`), t = "__axis", i[s.label] = N, i[s.value] = w, i[s.key] = { family: "integer", sqlType: "BIGINT" };
  }
  const a = e.ragged;
  if (a) {
    a.fields.forEach((p) => {
      if (!i[p]) throw new S(`unknown column ${p}`);
    });
    const c = i[a.fields[0]], r = a.fields.every((p) => i[p].sqlType === c.sqlType) ? c : c.family === "integer" ? { family: "integer", sqlType: "BIGINT" } : c.family === "floating" ? { family: "floating", sqlType: "DOUBLE" } : c.family === "string" ? { family: "string", sqlType: "VARCHAR" } : (() => {
      throw new S("ragged hierarchy fields of different types");
    })(), h = a.fields.map((p) => {
      const f = d(p), g = [`${f} IS NOT NULL`];
      return i[p].family === "floating" && g.push(`NOT isnan(${f})`), a.missing ? a.missing.length && g.push(`${f} NOT IN (${a.missing.map((C) => F(C, i[p])).join(", ")})`) : i[p].family === "string" && g.push(`${f} <> ''`), `COALESCE(${g.join(" AND ")}, FALSE)`;
    }), w = h.map((p, f) => h.slice(0, f + 1).map((g) => `CAST(${g} AS BIGINT)`).join(" + ")), N = [];
    a.fields.forEach((p, f) => {
      const g = f + 1, C = a.fields.map((O, A) => `WHEN ${h[A]} AND ${w[A]} = ${g}`);
      N.push(`CASE ${C.map((O, A) => `${O} THEN CAST(${d(a.fields[A])} AS ${r.sqlType})`).join(" ")} END AS ${d(`__rag${g}`)}`), N.push(`CASE ${C.map((O, A) => `${O} THEN CAST(${A} AS BIGINT)`).join(" ")} END AS ${d(`__ragf${g}`)}`), i[`__rag${g}`] = r, i[`__ragf${g}`] = { family: "integer", sqlType: "BIGINT" };
    }), N.push(`${w[w.length - 1]} AS ${d("__ragn")}`), i.__ragn = { family: "integer", sqlType: "BIGINT" }, o.push(`__ragged AS (SELECT *, ${N.join(", ")} FROM ${t})`), t = "__ragged";
  }
  return { ctes: o, relation: t, columns: i };
}
function Ie(e, n) {
  const i = e.columns || [];
  if (!i.length) throw new S("column members without column dimensions");
  const o = he(e, n);
  i.forEach(($) => {
    if (!o.columns[$]) throw new S(`unknown column ${$}`);
  });
  const t = (e.filters || []).map(($) => J($, o.columns)), s = i.map(d).join(", "), a = i.map(($) => `(${d($)} IS NULL) ASC, ${d($)} ASC`).join(", ");
  return `${o.ctes.length ? `WITH ${o.ctes.join(", ")} ` : ""}SELECT DISTINCT ${s} FROM ${o.relation}${t.length ? ` WHERE ${t.join(" AND ")}` : ""} ORDER BY ${a}`;
}
function Re(e, n) {
  var re;
  const i = he(e, n), { columns: o } = i, t = e.rows, s = (l) => {
    if (!o[l]) throw new S(`unknown column ${l}`);
  };
  t.forEach(s), (e.columns || []).forEach(s);
  const a = [...i.ctes], c = (e.filters || []).map((l) => J(l, o));
  a.push(`__e0 AS (SELECT * FROM ${i.relation}${c.length ? ` WHERE ${c.join(" AND ")}` : ""})`);
  const $ = /* @__PURE__ */ new Map();
  for (const l of e.measureFilters || []) {
    const E = `${l.level}:${l.cells ? 1 : 0}`;
    $.set(E, [...$.get(E) || [], l]);
  }
  const r = [];
  [...$.keys()].sort((l, E) => {
    const [u, _] = l.split(":").map(Number), [m, L] = E.split(":").map(Number);
    return u - m || _ - L;
  }).forEach((l) => {
    const E = $.get(l), [u, _] = l.split(":").map(Number), m = t.slice(0, u), L = _ ? [...m, ...e.columns || []] : m, T = new Set(E.map((D) => D.measure)), M = E.map((D) => {
      if (!pe.has(D.op)) throw new S(`measure filter ${D.op}`);
      return D.value === null || D.value === void 0 ? "FALSE" : `${d(D.measure)} ${D.op} ${v(D.value, void 0)}`;
    }), R = `__mf${u}${_ ? "c" : ""}`, U = d(m[m.length - 1]), W = e.ragged ? `(SELECT * FROM __e0 WHERE ${U} IS NOT NULL)` : "__e0";
    a.push(`${R} AS (SELECT * FROM (SELECT ${L.map(d).join(", ")}, ${fe(e, o, T, L).join(", ")} FROM ${W} GROUP BY ${L.map(d).join(", ")}) WHERE ${M.join(" AND ")})`);
    const ae = `EXISTS (SELECT 1 FROM ${R} g WHERE ${G("e", "g", L)})`;
    r.push(e.ragged ? `(e.${U} IS NULL OR ${ae})` : ae);
  }), a.push(`__e AS (SELECT * FROM __e0 e${r.length ? ` WHERE ${r.join(" AND ")}` : ""})`);
  const h = e.totals === "all_data" ? "__e0" : "__e", w = Te(e), N = be(e), p = {};
  N.forEach((l) => {
    const E = l.keys, u = [];
    if (e.ragged && E.length && u.push(`a.${d(E[E.length - 1])} IS NOT NULL`), e.totals === "all_data" && E.length && u.push(`EXISTS (SELECT 1 FROM __e v WHERE ${G("a", "v", E)})`), l.visibleParents) {
      const T = E.slice(0, -1), M = l.visibleParents.map((R) => `(${R.map((U, W) => F(U, o[T[W]])).join(", ")})`);
      a.push(`__vp${l.depth} (${T.map((R, U) => d(`k${U}`)).join(", ")}) AS (VALUES ${M.join(", ")})`), u.push(`EXISTS (SELECT 1 FROM __vp${l.depth} p WHERE ${T.map((R, U) => `a.${d(R)} IS NOT DISTINCT FROM p.${d(`k${U}`)}`).join(" AND ")})`);
    }
    const _ = `SELECT ${[...E.map(d), ...fe(e, o, void 0, E)].join(", ")} FROM ${h}${E.length ? ` GROUP BY ${E.map(d).join(", ")}` : ""}`, m = [
      ...t.map((T) => E.includes(T) ? `a.${d(T)}` : `CAST(NULL AS ${o[T].sqlType}) AS ${d(T)}`),
      ...w.map((T) => `a.${d(T)}`),
      `CAST(${l.depth} AS SMALLINT) AS ${b}`
    ], L = `__lvl${l.depth}`;
    p[l.depth] = L, a.push(`${L} AS (SELECT ${m.join(", ")} FROM (${_}) a${u.length ? ` WHERE ${u.join(" AND ")}` : ""})`);
  });
  const f = [...t, ...w, b].map(d).join(", ");
  a.push(`__tree AS (${N.map((l) => `SELECT ${f} FROM ${p[l.depth]}`).join(" UNION ALL ")})`);
  const g = e.sort || [], C = new Set(e.measures.map((l) => l.alias)), O = [...new Set(g.filter((l) => !t.includes(l.field) && C.has(l.field)).map((l) => l.field))];
  let A = "__tree";
  if (O.length) {
    const l = [], E = [];
    for (let u = 1; u <= t.length; u++) {
      const _ = p[u];
      O.forEach((m) => {
        const L = d(`__sort${u}_${m}`);
        E.push(_ ? `s${u}.${d(m)} AS ${L}` : `NULL AS ${L}`);
      }), _ && l.push(`LEFT JOIN ${_} s${u} ON ${G("u", `s${u}`, t.slice(0, u))}`);
    }
    a.push(`__sorted AS (SELECT u.*, ${E.join(", ")} FROM __tree u ${l.join(" ")})`), A = "__sorted";
  }
  const x = g.map((l, E) => ({ s: l, n: E })).filter(({ s: l }) => Array.isArray(l.member));
  if (x.length) {
    const l = [], E = [];
    for (let u = 1; u <= t.length; u++) {
      const _ = t.slice(0, u).map(d).join(", "), m = x.map(({ s: L, n: T }) => {
        const M = e.measures.find((W) => W.alias === L.field);
        if (!M) throw new S(`cell sort on unknown measure ${L.field}`);
        const R = d(`__cell${u}_${T}`);
        E.push(`c${u}.${R} AS ${R}`);
        const U = me(e.columns || [], L.member, o);
        return `${K(e, M, U, o, t.slice(0, u), L.member)} AS ${R}`;
      });
      l.push(`LEFT JOIN (SELECT ${_}, ${m.join(", ")} FROM ${h} GROUP BY ${_}) c${u} ON ${G("t", `c${u}`, t.slice(0, u))}`);
    }
    a.push(`__cells AS (SELECT t.*, ${E.join(", ")} FROM ${A} t ${l.join(" ")})`), A = "__cells";
  }
  const y = g.filter((l) => t.includes(l.field) && typeof l.semantic == "string");
  if (y.length) {
    const l = y.map((E) => `${Ce(`t.${d(E.field)}`)} AS ${d(`__key${t.indexOf(E.field) + 1}`)}`);
    a.push(`__semantic AS (SELECT t.*, ${l.join(", ")} FROM ${A} t)`), A = "__semantic";
  }
  const H = g.filter((l) => t.includes(l.field) && typeof l.by == "string");
  if (H.length) {
    const l = [], E = [];
    H.forEach((u) => {
      const _ = t.indexOf(u.field) + 1, m = t.slice(0, _).map(d).join(", "), L = d(`__key${_}`);
      E.push(`k${_}.${L} AS ${L}`), l.push(`LEFT JOIN (SELECT ${m}, MIN(${d(u.by)}) AS ${L} FROM ${h} GROUP BY ${m}) k${_} ON ${G("t", `k${_}`, t.slice(0, _))}`);
    }), a.push(`__keyed AS (SELECT t.*, ${E.join(", ")} FROM ${A} t ${l.join(" ")})`), A = "__keyed";
  }
  const I = [];
  if (e.subtotals === "none") {
    const l = t.length;
    I.push(`(CASE WHEN ${b} = 0 THEN 1 ELSE 0 END) ASC`);
    const E = /* @__PURE__ */ new Set();
    g.forEach((u, _) => {
      let m;
      !t.includes(u.field) && Array.isArray(u.member) ? m = d(`__cell${l}_${_}`) : t.includes(u.field) ? typeof u.by == "string" || typeof u.semantic == "string" ? m = d(`__key${t.indexOf(u.field) + 1}`) : (m = d(u.field), u.absolute || E.add(u.field)) : m = d(`__sort${l}_${u.field}`), u.absolute && (m = `abs(${m})`), I.push(`(${m} IS NULL) ${u.nullsFirst ? "DESC" : "ASC"}`, `${m} ${u.desc ? "DESC" : "ASC"}`);
    }), t.forEach((u) => {
      E.has(u) || I.push(`(${d(u)} IS NULL) ASC`, `${d(u)} ASC`);
    });
  }
  e.subtotals !== "none" && t.forEach((l, E) => {
    const u = E + 1;
    I.push(`(CASE WHEN ${b} >= ${u} THEN 1 ELSE 0 END) ${e.subtotals === "after" ? "DESC" : "ASC"}`);
    let _ = !1;
    g.forEach((m, L) => {
      let T;
      if (!t.includes(m.field) && Array.isArray(m.member)) T = d(`__cell${u}_${L}`);
      else if (!t.includes(m.field)) T = d(`__sort${u}_${m.field}`);
      else if (m.field === l && (typeof m.by == "string" || typeof m.semantic == "string")) T = d(`__key${u}`);
      else if (m.field === l)
        T = d(l), _ = !0;
      else return;
      m.absolute && (T = `abs(${T})`), I.push(`(${T} IS NULL) ${m.nullsFirst ? "DESC" : "ASC"}`, `${T} ${m.desc ? "DESC" : "ASC"}`);
    }), _ || I.push(`(${d(l)} IS NULL) ASC`, `${d(l)} ASC`);
  });
  const k = e.derived || [], Q = [...t, ...Le(e), b].map(d).join(", "), P = e.window || {}, Z = Number(P.offset || 0), X = P.limit === null || P.limit === void 0 ? null : Number(P.limit), ee = `${X !== null ? ` LIMIT ${X}` : ""}${Z || X !== null ? ` OFFSET ${Z}` : ""}`, te = I.length ? I.join(", ") : "1";
  if (!k.length) {
    if ((re = e.resultFilters) != null && re.length) throw new S("result filters require a derived measure");
    return `WITH ${a.join(`,
`)}
SELECT ${Q} FROM ${A} ORDER BY ${te}${ee}`;
  }
  const ge = t.map((l, E) => `CASE WHEN ${b} > ${E + 1} THEN ${d(l)} ELSE NULL END AS ${d(`__p${E}`)}`);
  a.push(`__ordered AS (SELECT *, ROW_NUMBER() OVER (ORDER BY ${te}) AS __ord, ${[...ge, "0 AS __one"].join(", ")} FROM ${A})`);
  const ne = [...new Set(k.filter((l) => l.func === "percent_of_total").map((l) => l.of))];
  let oe = "__ordered o";
  ne.length && (a.push(`__gt AS (SELECT ${ne.map((l) => `${d(l)} AS ${d(`__gt_${l}`)}`).join(", ")} FROM __ordered WHERE ${b} = 0)`), oe = "__ordered o CROSS JOIN __gt");
  const ie = [b, ...t.map((l, E) => d(`__p${E}`))].join(", "), Ne = k.map((l) => {
    const E = d(l.of);
    switch (l.func) {
      case "ratio": {
        const u = d(String(l.of2)), _ = l.nullValue === null || l.nullValue === void 0 ? "CAST(NULL AS DOUBLE)" : `CAST(${l.nullValue} AS DOUBLE)`;
        return `CASE WHEN ${u} IS NULL OR ${u} = 0 THEN ${_} ELSE CAST(${E} AS DOUBLE) / CAST(${u} AS DOUBLE) END`;
      }
      case "percent_of_total": {
        const u = d(`__gt_${l.of}`);
        return `CASE WHEN ${u} IS NULL OR ${u} = 0 THEN CAST(NULL AS DOUBLE) ELSE CAST(${E} AS DOUBLE) / CAST(${u} AS DOUBLE) END`;
      }
      case "percent_of_parent": {
        const u = [
          `p.${b} = o.${b} - 1`,
          ...t.map((_, m) => `p.${d(_)} IS NOT DISTINCT FROM o.${d(`__p${m}`)}`)
        ].join(" AND ");
        return `CAST(${E} AS DOUBLE) / NULLIF(CAST((SELECT p.${E} FROM __ordered p WHERE ${u}) AS DOUBLE), 0)`;
      }
      case "rank":
      case "dense_rank": {
        const u = l.func === "rank" ? "RANK" : "DENSE_RANK", _ = l.desc === !1 ? "ASC" : "DESC";
        return `CASE WHEN ${E} IS NULL THEN NULL ELSE CAST(${u}() OVER (PARTITION BY ${ie} ORDER BY (${E} IS NULL) ASC, ${E} ${_}) AS BIGINT) END`;
      }
      case "cumulative":
      case "moving_avg": {
        const [u, _] = l.frame ? [l.frame[0], l.frame[1]] : [null, 0], m = `ROWS BETWEEN ${de(u, !0)} AND ${de(_, !1)}`;
        return `${l.func === "cumulative" ? `SUM(${E})` : `AVG(CAST(${E} AS DOUBLE))`} OVER (PARTITION BY ${ie} ORDER BY __ord ${m})`;
      }
      default:
        throw new S(`derived measure ${l.func}`);
    }
  });
  a.push(`__derived AS (SELECT o.*, ${k.map((l, E) => `${Ne[E]} AS ${d(l.alias)}`).join(", ")} FROM ${oe})`);
  const se = (e.resultFilters || []).map(({ field: l, op: E, value: u }) => {
    if (!t.length || !["=", "!=", "<", "<=", ">", ">="].includes(E) || typeof u != "number" || !Number.isFinite(u) || Math.abs(u) > Number.MAX_SAFE_INTEGER)
      throw new S("invalid result filter");
    return `${d(l)} ${E === "!=" ? "<>" : E} ${v(u, void 0)}`;
  }), _e = se.length ? ` WHERE ${b} <> ${t.length} OR (${se.join(" AND ")})` : "";
  return `WITH ${a.join(`,
`)}
SELECT ${Q} FROM __derived${_e} ORDER BY __ord${ee}`;
}
const Ue = {
  sum: "sum",
  avg: "avg",
  mean: "avg",
  min: "min",
  max: "max",
  count: "count",
  count_distinct: "count_distinct",
  distinct_count: "count_distinct",
  median: "median",
  stddev: "stddev",
  variance: "variance",
  percentile: "percentile",
  weighted_avg: "weighted_avg",
  wavg: "weighted_avg",
  weighted_mean: "weighted_avg",
  first: "first",
  last: "last",
  // REQ-AGG-008: need an order field
  array_agg: "array_agg"
  // REQ-AGG-009: ordered by its order field when given, else by value
}, De = {
  rank: "rank",
  dense_rank: "dense_rank",
  cumulative: "cumulative",
  running_avg: "moving_avg",
  moving_avg: "moving_avg",
  percent_of_total: "percent_of_total",
  percent_of_grand_total: "percent_of_total",
  percent_of_parent: "percent_of_parent"
}, ve = {
  eq: "=",
  equals: "=",
  "=": "=",
  ne: "!=",
  not_eq: "!=",
  not_equals: "!=",
  "!=": "!=",
  gt: ">",
  ">": ">",
  gte: ">=",
  ">=": ">=",
  lt: "<",
  "<": "<",
  lte: "<=",
  "<=": "<=",
  in: "in",
  set: "in",
  not_in: "not_in",
  notin: "not_in",
  between: "between",
  contains: "contains",
  not_contains: "not_contains",
  notcontains: "not_contains",
  starts_with: "starts_with",
  startswith: "starts_with",
  ends_with: "ends_with",
  endswith: "ends_with",
  is_null: "is_null",
  isnull: "is_null",
  is_not_null: "is_not_null",
  isnotnull: "is_not_null"
}, Fe = "__null__";
function He(e) {
  if (!Number.isFinite(e)) throw new S("non-finite float in a path");
  if (e === 0) return Object.is(e, -0) ? "-0.0" : "0.0";
  const [n, i] = e.toExponential().split("e"), o = Number(i), t = n.startsWith("-"), s = n.replace("-", "").replace(".", "");
  let a;
  if (o >= -4 && o < 16)
    if (o >= 0) {
      const c = s.slice(0, o + 1).padEnd(o + 1, "0"), $ = s.slice(o + 1);
      a = `${c}.${$ || "0"}`;
    } else
      a = `0.${"0".repeat(-o - 1)}${s}`;
  else {
    const c = s.length > 1 ? `${s[0]}.${s.slice(1)}` : s, $ = Math.abs(o) < 10 ? `0${Math.abs(o)}` : String(Math.abs(o));
    a = `${c}e${o < 0 ? "-" : "+"}${$}`;
  }
  return t ? `-${a}` : a;
}
function Be(e, n) {
  let i, o;
  if (e == null)
    i = "none", o = null;
  else if (typeof e == "boolean")
    i = "bool", o = e;
  else if (typeof e == "bigint")
    i = "int", o = e.toString();
  else if (typeof e == "number")
    n === "integer" ? (i = "int", o = String(Math.trunc(e))) : (i = "float", o = He(e));
  else if (typeof e == "string")
    i = "str", o = e;
  else
    throw new S(`path value of type ${typeof e}`);
  return `{"type":${JSON.stringify(i)},"value":${JSON.stringify(o)},"version":1}`;
}
function Me(e, n) {
  return `[${e.map((i, o) => JSON.stringify(Be(i, n[o]))).join(",")}]`;
}
function Y(e, n, i) {
  if (e == null || e === Fe) return null;
  if (n.family === "integer" || n.family === "floating" || n.family === "decimal") {
    if (typeof e == "number") return e;
    const o = typeof e == "string" && e.trim() !== "" ? Number(e) : NaN;
    if (!Number.isFinite(o)) throw new S(`${i}: non-numeric value for a numeric column`);
    if (n.family === "integer" && !Number.isInteger(o)) throw new S(`${i}: fractional value for an integer column`);
    return o;
  }
  if (n.family === "string") {
    if (typeof e != "string") throw new S(`${i}: non-text value for a text column`);
    return e;
  }
  if (n.family === "boolean" && typeof e == "boolean") return e;
  throw new S(`${i}: ${n.family} column`);
}
function je(e, n, i) {
  const o = String(n.type || "").trim().toLowerCase(), t = n.caseSensitive !== !1;
  if (o === "empty" || o === "blank" || o === "not_empty" || o === "not_blank") {
    if (i.family !== "string") throw new S(`${o} on a ${i.family} column`);
    const c = { op: "or", conditions: [{ field: e, op: "is_null" }, { field: e, op: "=", value: "" }] };
    return o.startsWith("not") ? { op: "and", conditions: [{ field: e, op: "is_not_null" }, { field: e, op: "!=", value: "" }] } : c;
  }
  const s = ve[o];
  if (!s) throw new S(`filter clause ${o}`);
  if (s === "is_null" || s === "is_not_null") return { field: e, op: s };
  if (s === "in" || s === "not_in") {
    const c = (Array.isArray(n.values) ? n.values : Array.isArray(n.value) ? n.value : [n.value]).map(($) => Y($, i, `filter ${e}`));
    return { field: e, op: s, value: c };
  }
  if (s === "between") {
    const c = Array.isArray(n.values) ? n.values : Array.isArray(n.value) ? n.value : [];
    if (c.length !== 2) throw new S("between needs two values");
    return { field: e, op: s, value: c.map(($) => Y($, i, `filter ${e}`)) };
  }
  if (s === "contains" || s === "not_contains" || s === "starts_with" || s === "ends_with") {
    if (i.family !== "string" || typeof n.value != "string") throw new S(`${s} on a non-text value`);
    return { field: e, op: s, value: n.value, caseSensitive: t };
  }
  const a = Y(n.value, i, `filter ${e}`);
  if (a === null) throw new S(`comparison ${s} with NULL on ${e}`);
  return { field: e, op: s, value: a, ...i.family === "string" ? { caseSensitive: t } : {} };
}
function xe(e, n) {
  const i = n[e.field];
  if (!i) throw new S(`filter on unknown column ${e.field}`);
  const o = e.clauses.map((t) => je(e.field, t, i));
  if (o.length === 0) throw new S("empty filter");
  return o.length === 1 ? o[0] : { op: e.operator === "OR" ? "or" : "and", conditions: o };
}
function Se(e, n, i) {
  const o = Ue[String(e.agg || "").toLowerCase()];
  if (!o) throw new S(`aggregation ${e.agg}`);
  if (!i[e.field]) throw new S(`measure on unknown column ${e.field}`);
  const t = { alias: n, agg: o, field: e.field };
  if (o === "weighted_avg") {
    if (!e.weightField || !i[e.weightField]) throw new S("weighted_avg without a known weight");
    t.weight = e.weightField;
  }
  if (o === "first" || o === "last") {
    if (!e.orderBy || !i[e.orderBy]) throw new S(`${o} without a known order field`);
    t.orderBy = e.orderBy;
  }
  if (o === "array_agg" && e.orderBy) {
    if (!i[e.orderBy]) throw new S("array_agg over an unknown order field");
    t.orderBy = e.orderBy;
  }
  if (o === "percentile") {
    const s = e.percentile === void 0 ? 0.5 : Number(e.percentile);
    if (!(s >= 0 && s <= 1)) throw new S("percentile outside [0, 1]");
    t.q = s;
  }
  return t;
}
function We(e, n, i) {
  return e.map((o, t) => {
    const s = i[n[t]];
    if (o === "null") throw new S('ambiguous "null" label in an expanded path (send rowKey)');
    return Y(o, s, "expanded path");
  });
}
function Ge(e, n) {
  if (e.kind !== "data") throw new S(`request kind ${e.kind}`);
  if (e.viewMode !== "pivot") throw new S(`view mode ${e.viewMode}`);
  if (e.layoutMode === "tabular") throw new S("tabular layout");
  if (e.showSubtotalFooters) throw new S("subtotal footers");
  if (e.groupAllowUnbalanced) throw new S("unbalanced grouping");
  if (e.customDimensions.length) throw new S("custom dimensions");
  if (e.measureAxis.placement === "rows") throw new S("measures on rows");
  const i = e.sortOptions || {};
  if (i.nulls && i.nulls !== "last" || i.columnSortBy || Object.values(i.fieldOptions || {}).some((r) => r && (r.sortType || r.sortKeyField || r.absoluteSort)) || Object.values(i.columnOptions || {}).some((r) => r && (r.sortType || r.sortKeyField || r.absoluteSort)))
    throw new S("sort options");
  e.rowFields.forEach((r) => {
    if (!n[r]) throw new S(`row field ${r}`);
  }), e.colFields.forEach((r) => {
    if (!n[r]) throw new S(`column field ${r}`);
  });
  const o = [], t = [];
  for (const r of e.valConfigs) {
    if (r.agg === "formula" || r.formula) throw new S("formula measures");
    const h = r.id || `${r.field}_${r.agg}`, w = r.windowFn ? De[String(r.windowFn).toLowerCase()] : void 0;
    if (r.windowFn && !w) throw new S(`window function ${r.windowFn}`);
    if (w) {
      if (e.colFields.length) throw new S("window measures with column pivot");
      o.push(Se(r, `__base_${h}`, n)), t.push({ alias: h, func: w, of: `__base_${h}` });
    } else
      o.push(Se(r, h, n));
  }
  if (!o.length) throw new S("no measures");
  const s = new Set(o.map((r) => r.alias)), a = [];
  for (const r of e.sorting) {
    if (r.sortType || r.sortKeyField) throw new S("sort type");
    if (e.rowFields.includes(r.id) || s.has(r.id)) {
      if (s.has(r.id) && e.colFields.length) throw new S("measure sort with column pivot");
      a.push({ field: r.id, desc: !!r.desc, ...r.absoluteSort ? { absolute: !0 } : {} });
    } else
      throw new S(`sort by ${r.id}`);
  }
  if (e.expandedAmbiguous) throw new S("expanded path with an empty or NULL member (send rowKey)");
  let c;
  if (e.expandedAll) {
    if (e.collapsedPaths.length) throw new S("collapsed paths under expand-all");
    c = null;
  } else
    c = e.expandedPaths.filter((r) => r.length > 0 && r.length < e.rowFields.length).map((r) => We(r, e.rowFields, n));
  return { query: {
    dataset: e.table,
    rows: [...e.rowFields],
    measures: o,
    filters: e.filters.map((r) => xe(r, n)),
    sort: a,
    totals: "visible",
    expanded: c,
    columns: [...e.colFields],
    columnMembers: [],
    derived: t
  }, families: e.rowFields.map((r) => n[r].family) };
}
function ke(e) {
  return e.map((n) => n == null ? "null" : String(n)).join("_");
}
function j(e) {
  if (typeof e == "bigint") {
    const n = Number(e);
    if (!Number.isSafeInteger(n)) throw new S("integer result beyond 2^53", !1);
    return n;
  }
  return e;
}
function Pe(e) {
  return e.map((n) => n == null ? "" : String(n)).join("|||");
}
function Ye(e, n, i) {
  const { query: o, families: t } = n, s = o.rows, a = o.columnMembers || [], c = a.map(ke);
  if (new Set(c).size !== c.length) throw new S("ambiguous pivot column labels");
  const $ = e.valConfigs.map((N) => N.id || `${N.field}_${N.agg}`), r = e.expandedAll ? null : new Set(e.expandedPaths.map((N) => N.join("|||"))), h = [];
  let w = null;
  for (const N of i) {
    const p = Number(j(N[b])), f = s.slice(0, p).map((y) => j(N[y])), g = {};
    if (a.length ? (a.forEach((y, H) => o.measures.forEach((I) => {
      g[`${c[H]}_${I.alias}`] = j(N[V(H, I.alias)]);
    })), o.measures.forEach((y) => {
      g[`__RowTotal__${y.alias}`] = j(N[y.alias]);
    })) : $.forEach((y) => {
      g[y] = j(N[y]);
    }), p === 0) {
      s.length === 0 && h.push({ ...g, _id: "All", _path: "All", _rowKey: "[]", depth: 0, _has_children: !1, _is_expanded: !1 }), w = {
        ...g,
        _id: "Grand Total",
        _path: "__grand_total__",
        _rowKey: "[]",
        depth: 0,
        _isTotal: !0,
        __isGrandTotal__: !0,
        _has_children: !1,
        _is_expanded: !1,
        ...s.length ? { [s[0]]: "Grand Total" } : {}
      };
      continue;
    }
    const C = Pe(f), O = p < s.length, A = f[p - 1], x = {
      ...g,
      _id: A == null ? "null" : String(A),
      _path: C,
      _rowKey: Me(f, t),
      depth: p - 1,
      _has_children: O,
      _is_expanded: O && (r === null || r.has(f.map((y) => String(y)).join("|||")))
    };
    s.slice(0, p).forEach((y, H) => {
      x[y] = f[H];
    }), h.push(x);
  }
  return e.includeGrandTotal || e.showGrandTotal || (w = null), { rows: h, grandTotalRow: w, colCombinations: c };
}
function z(e) {
  const n = e;
  if (!n || typeof n.toArray != "function") throw new S("connection returned no Arrow table");
  return n.toArray().map((i) => {
    const o = i;
    return typeof o.toJSON == "function" ? o.toJSON() : i;
  });
}
const Ke = [
  [/^(VARCHAR|TEXT|STRING|CHAR|BPCHAR)/, "string"],
  [/^(TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT|UTINYINT|USMALLINT|UINTEGER|UBIGINT|INT)/, "integer"],
  [/^(FLOAT|DOUBLE|REAL)/, "floating"],
  [/^DECIMAL/, "decimal"],
  [/^BOOL/, "boolean"],
  [/^DATE$/, "date"],
  [/^TIMESTAMP/, "timestamp"]
];
function Ve(e) {
  const n = e.toUpperCase(), i = Ke.find(([o]) => o.test(n));
  return i ? i[1] : "other";
}
async function Je(e, n) {
  const i = z(await e.query(`DESCRIBE ${'"' + n.replace(/"/g, '""') + '"'}`)), o = {};
  for (const t of i) {
    const s = String(t.column_type);
    o[String(t.column_name)] = { sqlType: s, family: Ve(s) };
  }
  return o;
}
async function Xe(e, n, i) {
  const o = await Je(n, i), t = Ge(e, o), s = { table: i, columns: o };
  if (t.query.columns && t.query.columns.length) {
    const c = z(await n.query(Ie(t.query, s)));
    t.query.columnMembers = c.map(($) => (t.query.columns || []).map((r) => j($[r])));
  }
  const a = Re(t.query, s);
  return { ...Ye(e, t, z(await n.query(a))), sql: a };
}
export {
  S as EmitterUnsupported,
  Me as canonicalPath,
  Be as canonicalScalar,
  Je as describeColumns,
  Ve as familyOf,
  Ge as planToQuery,
  He as pythonFloatRepr,
  Xe as runClientCore,
  Ye as shapeRows
};
