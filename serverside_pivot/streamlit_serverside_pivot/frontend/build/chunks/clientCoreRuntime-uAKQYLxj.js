import { g as Re, r as Ne } from "./index-CdYjZe4j.js";
class S extends Error {
  constructor(n, s = !0) {
    super(`emitter does not support: ${n}`), this.fallbackAllowed = s, this.name = "EmitterUnsupported";
  }
}
const I = "__depth", ge = /* @__PURE__ */ new Set(["contains", "not_contains", "starts_with", "ends_with"]), Ue = /* @__PURE__ */ new Set(["=", "!=", ...ge]), Ae = /* @__PURE__ */ new Set(["=", "!=", ">", ">=", "<", "<="]), De = /* @__PURE__ */ new Set(["integer", "floating", "decimal"]);
function d(e) {
  return `"${String(e).replace(/"/g, '""')}"`;
}
function X(e, n) {
  return `__c${e}__${n}`;
}
function He(e) {
  const n = e.measures.map((t) => t.alias), s = (e.derived || []).map((t) => t.alias), o = [];
  return (e.columnMembers || []).forEach((t, i) => e.measures.forEach((r) => o.push(X(i, r.alias)))), [...n, ...s, ...o];
}
function ve(e) {
  const n = [];
  return (e.columnMembers || []).forEach((s, o) => e.measures.forEach((t) => n.push(X(o, t.alias)))), [...e.measures.map((s) => s.alias), ...n];
}
function F(e, n) {
  if (e == null) return "NULL";
  if (typeof e == "boolean") return e ? "TRUE" : "FALSE";
  if (typeof e == "number") {
    if (!Number.isFinite(e)) throw new S(`non-finite number ${e}`);
    return n && n.family === "decimal" ? `CAST('${e}' AS ${n.sqlType})` : String(e);
  }
  if (typeof e == "bigint") return e.toString();
  if (typeof e == "string") {
    const s = `'${e.replace(/'/g, "''")}'`;
    return n && (De.has(n.family) || n.family === "date" || n.family === "timestamp") ? `CAST(${s} AS ${n.sqlType})` : s;
  }
  throw new S(`literal ${JSON.stringify(e)}`);
}
function M(e, n) {
  return e == null ? `CAST(NULL AS ${n.sqlType})` : `CAST(${F(e, n)} AS ${n.sqlType})`;
}
function V(e, n) {
  if ("conditions" in e) {
    const l = String(e.op).toLowerCase();
    if (l !== "and" && l !== "or") throw new S(`filter group operator ${e.op}`);
    const E = (e.conditions || []).map((A) => V(A, n));
    if (E.length === 0) throw new S("empty filter group");
    return `(${E.join(l === "and" ? " AND " : " OR ")})`;
  }
  const s = String(e.field), o = n[s];
  if (!o) throw new S(`unknown column ${s}`);
  const t = d(s), i = String(e.op), r = e.caseSensitive !== !1, a = e.value;
  if (ge.has(i)) {
    if (typeof a != "string") throw new S(`${i} needs a string`);
    const l = r ? t : `lower(${t})`, E = F(r ? a : a.toLowerCase(), void 0), A = {
      contains: `contains(${l}, ${E})`,
      not_contains: `NOT contains(${l}, ${E})`,
      starts_with: `starts_with(${l}, ${E})`,
      ends_with: `ends_with(${l}, ${E})`
    }[i];
    return `(${t} IS NOT NULL AND COALESCE(${A}, FALSE))`;
  }
  if (i === "between") {
    const [l, E] = Array.isArray(a) ? a : [];
    return l == null || E === null || E === void 0 ? "FALSE" : `(${t} IS NOT NULL AND ${t} >= ${F(l, o)} AND ${t} <= ${F(E, o)})`;
  }
  if (Ae.has(i))
    return a == null ? "FALSE" : !r && Ue.has(i) && typeof a == "string" && o.family === "string" ? `(${t} IS NOT NULL AND lower(${t}) ${i} ${F(a.toLowerCase(), void 0)})` : `(${t} IS NOT NULL AND ${t} ${i} ${F(a, o)})`;
  if (i === "in" || i === "not_in") {
    const l = Array.isArray(a) ? a : [a], E = l.filter((m) => m != null), A = E.length !== l.length, f = E.map((m) => F(m, o)).join(", ");
    if (i === "in") {
      const m = E.length ? `${t} IN (${f})` : "FALSE";
      return A ? `(${m} OR ${t} IS NULL)` : `(${m})`;
    }
    if (!E.length) return A ? `(${t} IS NOT NULL)` : "TRUE";
    const h = `COALESCE(${t} NOT IN (${f}), FALSE)`;
    return A ? `(${h} AND ${t} IS NOT NULL)` : `(${h} OR ${t} IS NULL)`;
  }
  if (i === "is_empty" || i === "is_not_empty") {
    const l = n[e.field], E = l && l.family === "string" ? `(${t} IS NULL OR trim(${t}) = '')` : `(${t} IS NULL)`;
    return i === "is_empty" ? E : `(NOT ${E})`;
  }
  if (i === "is_null") return `(${t} IS NULL)`;
  if (i === "is_not_null") return `(${t} IS NOT NULL)`;
  throw new S(`operator ${i}`);
}
function _e(e) {
  const n = /^DECIMAL\(\s*(\d+)\s*,\s*(\d+)\s*\)$/i.exec(e.trim());
  return n ? { precision: Number(n[1]), scale: Number(n[2]) } : null;
}
function we(e, n) {
  return n + Math.min(12, Math.max(0, 38 - e));
}
function fe(e) {
  return `1${"0".repeat(e)}`;
}
function Fe(e, n, s) {
  const o = we(n, s), t = o - s, i = fe(t), r = fe(o), a = `CAST(REPLACE(CAST(SUM(${e}) AS VARCHAR), '.', '') AS HUGEINT)`, l = `CAST(NULLIF(COUNT(${e}), 0) AS HUGEINT)`, E = `ABS(${a})`, A = `divide(${E}, ${l})`, h = `(${`mod(${E}, ${l})`} * CAST('${i}' AS HUGEINT))`, m = `divide(${h}, ${l})`, $ = `mod(${h}, ${l})`, N = `(${A} * CAST('${i}' AS HUGEINT) + ${m} + CASE WHEN ${$} * CAST(2 AS HUGEINT) >= ${l} THEN CAST(1 AS HUGEINT) ELSE CAST(0 AS HUGEINT) END)`, y = `(CASE WHEN ${a} < CAST(0 AS HUGEINT) AND ${N} > CAST(0 AS HUGEINT) THEN '-' ELSE '' END)`, L = o === 0 ? `(${y} || CAST(${N} AS VARCHAR))` : `(${y} || CAST(divide(${N}, CAST('${r}' AS HUGEINT)) AS VARCHAR) || '.' || LPAD(CAST(mod(${N}, CAST('${r}' AS HUGEINT)) AS VARCHAR), ${o}, '0'))`;
  return `(CASE WHEN COUNT(${e}) = 0 THEN NULL ELSE CAST(${L} AS DECIMAL(38, ${o})) END)`;
}
function Me(e, n, s) {
  const o = e.measures.find((r) => r.alias === n);
  if (!o || !o.field) return;
  const t = s[o.field];
  if (!t || t.family !== "decimal") return;
  const i = _e(t.sqlType);
  if (!i) return t;
  if (o.agg === "avg")
    return { family: "decimal", sqlType: `DECIMAL(38, ${we(i.precision, i.scale)})` };
  if (o.agg === "sum")
    return { family: "decimal", sqlType: `DECIMAL(38, ${i.scale})` };
  if (o.agg === "min" || o.agg === "max") return t;
}
function ue(e, n, s) {
  const o = (r) => n ? `CASE WHEN ${n} THEN ${d(r)} END` : d(r);
  if (!e.field) {
    if (e.agg !== "count") throw new S(`${e.agg} without a field`);
    return n ? `COUNT(CASE WHEN ${n} THEN 1 END)` : "COUNT(*)";
  }
  const t = o(e.field), i = `CAST(${t} AS DOUBLE)`;
  switch (e.agg) {
    // Typed as Ibis types it: an integer sum is BIGINT (DuckDB would widen it to HUGEINT).
    case "sum":
      return s[e.field] && s[e.field].family === "integer" ? `CAST(SUM(${t}) AS BIGINT)` : `SUM(${t})`;
    case "count":
      return `COUNT(${t})`;
    case "avg": {
      const r = s[e.field], a = r && r.family === "decimal" ? _e(r.sqlType) : null;
      return a ? Fe(t, a.precision, a.scale) : `AVG(${t})`;
    }
    case "min":
      return `MIN(${t})`;
    case "max":
      return `MAX(${t})`;
    case "count_distinct":
      return `COUNT(DISTINCT ${t})`;
    case "median":
      return `QUANTILE_CONT(${i}, 0.5)`;
    case "stddev":
      return `STDDEV_SAMP(${i})`;
    case "variance":
      return `VAR_SAMP(${i})`;
    case "percentile":
      if (typeof e.q != "number") throw new S("percentile without q");
      return `QUANTILE_CONT(${i}, ${e.q})`;
    case "weighted_avg": {
      if (!e.weight) throw new S("weighted_avg without a weight");
      const r = o(e.weight), a = `(${t}) IS NOT NULL AND (${r}) IS NOT NULL`, l = `SUM(CASE WHEN ${a} THEN CAST(${t} AS DOUBLE) * CAST(${r} AS DOUBLE) END)`, E = `SUM(CASE WHEN ${a} THEN CAST(${r} AS DOUBLE) END)`;
      return `CASE WHEN COALESCE(${E}, 0) = 0 THEN NULL ELSE ${l} / ${E} END`;
    }
    case "first":
    case "last": {
      if (!e.orderBy) throw new S(`${e.agg} without an order field`);
      const r = o(e.orderBy);
      return `${e.agg.toUpperCase()}(${t} ORDER BY ${r} ASC, ${t} ASC) FILTER (WHERE (${t}) IS NOT NULL AND (${r}) IS NOT NULL)`;
    }
    case "array_agg": {
      if (!e.orderBy) return `ARRAY_AGG(${t} ORDER BY ${t} ASC) FILTER (WHERE (${t}) IS NOT NULL)`;
      const r = o(e.orderBy);
      return `ARRAY_AGG(${t} ORDER BY ${r} ASC, ${t} ASC) FILTER (WHERE (${t}) IS NOT NULL AND (${r}) IS NOT NULL)`;
    }
    default:
      throw new S(`aggregation ${e.agg}`);
  }
}
function Z(e, n, s) {
  return e.map((o, t) => n[t] === null || n[t] === void 0 ? `${d(o)} IS NULL` : `${d(o)} IS NOT DISTINCT FROM ${M(n[t], s[o])}`).join(" AND ");
}
function ee(e, n, s, o, t, i = null) {
  const r = (l) => ee(e, l, s, o, t, i), a = n.args;
  switch (n.op) {
    case "null":
      return "CAST(NULL AS DOUBLE)";
    case "num":
      return `CAST(${Number(a[0])} AS DOUBLE)`;
    case "ref": {
      const l = e.measures.find((E) => E.alias === a[0]);
      if (!l) throw new S(`formula over unknown measure ${String(a[0])}`);
      return `CAST(${q(e, l, s, o, t, i)} AS DOUBLE)`;
    }
    case "round":
      return `ROUND(${r(a[0])}, ${Number(a[1])})`;
    case "pow": {
      const l = Number(a[1]);
      let E = r(a[0]);
      return Number.isInteger(l) || (E = `(CASE WHEN ${E} < 0 THEN NULL ELSE ${E} END)`), l < 0 && (E = `(CASE WHEN ${E} = 0 THEN NULL ELSE ${E} END)`), `POWER(${E}, CAST(${l} AS DOUBLE))`;
    }
    case "+":
    case "-":
    case "*":
      return `(${r(a[0])} ${n.op} ${r(a[1])})`;
    case "/":
      return `(CASE WHEN ${r(a[1])} = 0 THEN NULL ELSE ${r(a[0])} / ${r(a[1])} END)`;
    case "neg":
      return `(-${r(a[0])})`;
    case "abs":
      return `ABS(${r(a[0])})`;
    case "ceil":
      return `CEIL(${r(a[0])})`;
    case "floor":
      return `FLOOR(${r(a[0])})`;
    case "trunc":
      return `TRUNC(${r(a[0])})`;
    case "min":
    case "max": {
      const l = a.map(r);
      return `(CASE WHEN ${l.map((E) => `${E} IS NULL`).join(" OR ")} THEN NULL ELSE ${n.op === "min" ? "LEAST" : "GREATEST"}(${l.join(", ")}) END)`;
    }
    default:
      throw new S(`formula operator ${n.op}`);
  }
}
function q(e, n, s, o, t, i = null) {
  if (n.agg === "formula") {
    const $ = ee(e, n.expr, s, o, t, i);
    return `(CASE WHEN isnan(${$}) OR isinf(${$}) THEN NULL ELSE ${$} END)`;
  }
  if (n.agg !== "member") return ue(n, s, o);
  const r = e.unpivot;
  if (!r) throw new S("member aggregation without a measure axis");
  const l = r.members.some(($) => $.agg === "array_agg") ? `${o[r.value].sqlType}[]` : o[r.value].sqlType, E = (e.columns || []).indexOf(r.label), A = i !== null && E >= 0 ? i[E] : void 0;
  if (A !== void 0 && (t = [...t, r.label]), !t.includes(r.label)) return `MIN(CAST(NULL AS ${l}))`;
  const f = { family: "string", sqlType: "VARCHAR" }, h = A === void 0 ? r.members : r.members.filter(($) => $.label === A);
  if (A !== void 0 && !h.length) return `MIN(CAST(NULL AS ${l}))`;
  const m = h.map(($) => {
    const N = `${d(r.label)} = ${M($.label, f)}`, y = {
      alias: $.label,
      agg: String($.agg),
      field: $.field,
      weight: $.weight,
      q: $.q,
      orderBy: $.orderBy
    }, L = s ? `(${N}) AND (${s})` : N;
    if ($.agg === "formula") {
      const C = ee(e, $.expr, L, o, t, i);
      return [N, `CAST((CASE WHEN isnan(${C}) OR isinf(${C}) THEN NULL ELSE ${C} END) AS ${l})`];
    }
    return [N, `CAST(${ue(y, L, o)} AS ${l})`];
  });
  return A !== void 0 ? m[0][1] : `CASE ${m.map(([$, N]) => `WHEN BOOL_OR(${$}) THEN ${N}`).join(" ")} ELSE CAST(NULL AS ${l}) END`;
}
const j = "[\\t\\n\\f\\r ]*", de = `^${j}([0-9]+(?:\\.[0-9]+)?)${j}([A-Za-z])${j}$`, Be = `^${j}([0-9]{4})-([0-9]{2})-([0-9]{2})${j}$`, Se = `^${j}([A-Za-z]+)[\\t\\n\\f\\r ]+([0-9]{4})${j}$`, je = ["jan", "feb", "mar", "apr", "may", "jun", "jul", "aug", "sep", "oct", "nov", "dec"];
function xe(e) {
  const n = (m, $) => `NULLIF(regexp_extract(${e}, '${m}', ${$}), '')`, s = `CAST(${n(de, 1)} AS DOUBLE)`, t = `CASE ${`lower(${n(de, 2)})`} WHEN 'd' THEN 1.0 WHEN 'w' THEN 7.0 WHEN 'm' THEN 30.4375 WHEN 'y' THEN 365.25 END`, [i, r, a] = [1, 2, 3].map((m) => `CAST(${n(Be, m)} AS DOUBLE)`), l = `((${i} - 1970.0) * 365.25 + (${r} - 1.0) * 30.4375 + ${a})`, E = `CAST(${n(Se, 2)} AS DOUBLE)`, f = `CASE ${`substr(lower(${n(Se, 1)}), 1, 3)`} ${je.map((m, $) => `WHEN '${m}' THEN ${$ + 1}.0`).join(" ")} END`, h = `((${E} - 1970.0) * 365.25 + (${f} - 1.0) * 30.4375)`;
  return `CAST(CASE WHEN ${s} IS NOT NULL AND (${t}) IS NOT NULL THEN ${s} * (${t}) WHEN ${i} IS NOT NULL THEN ${l} WHEN ${h} IS NOT NULL THEN ${h} END AS DOUBLE)`;
}
function Ee(e, n, s, o) {
  const t = e.measures.filter((i) => !s || s.has(i.alias)).map((i) => `${q(e, i, null, n, o)} AS ${d(i.alias)}`);
  return s || (e.columnMembers || []).forEach((i, r) => {
    const a = Z(e.columns || [], i, n);
    e.measures.forEach((l) => t.push(
      // a cell fixes its column members (REQ-DIM-006)
      `${q(e, l, a, n, o, i)} AS ${d(X(r, l.alias))}`
    ));
  }), t;
}
function me(e) {
  return JSON.stringify(e);
}
function We(e) {
  if (e.subtotals === "none")
    return [.../* @__PURE__ */ new Set([0, e.rows.length])].map((t) => ({ depth: t, keys: e.rows.slice(0, t), visibleParents: null }));
  const n = e.expanded === void 0 || e.expanded === null ? null : e.expanded.map((t) => [...t]), s = n ? new Set(n.map(me)) : null, o = [];
  for (let t = 0; t <= e.rows.length; t++) {
    let i = null;
    n && t > 1 && (i = n.filter((r) => r.length === t - 1 && Array.from({ length: t - 2 }, (a, l) => l + 1).every((a) => s.has(me(r.slice(0, a))))), i.length === 0) || o.push({ depth: t, keys: e.rows.slice(0, t), visibleParents: i });
  }
  return o;
}
function K(e, n, s, o) {
  return s.map((t, i) => `${e}.${d(t)} IS NOT DISTINCT FROM ${n}.${d(s[i])}`).join(" AND ");
}
function pe(e, n) {
  return e == null ? n ? "UNBOUNDED PRECEDING" : "UNBOUNDED FOLLOWING" : e === 0 ? "CURRENT ROW" : e < 0 ? `${-e} PRECEDING` : `${e} FOLLOWING`;
}
function te(e, n) {
  const s = { ...n.columns }, o = [];
  let t = d(n.table);
  (e.categories || []).forEach((a, l) => {
    if (s[a.name]) throw new S(`category ${a.name} collides with a column`);
    const E = [...a.rules.map(($) => $.label), a.fallback];
    let A;
    if (E.every(($) => typeof $ == "string")) A = { family: "string", sqlType: "VARCHAR" };
    else if (E.every(($) => typeof $ == "number" && Number.isInteger($))) A = { family: "integer", sqlType: "BIGINT" };
    else if (E.every(($) => typeof $ == "number")) A = { family: "floating", sqlType: "DOUBLE" };
    else throw new S(`category ${a.name} mixes label types`);
    const f = a.rules.map(($) => `WHEN ${V($.when, s)} THEN ${M($.label, A)}`), h = f.length ? `CASE ${f.join(" ")} ELSE ${M(a.fallback, A)} END` : M(a.fallback, A), m = `__cat${l}`;
    o.push(`${m} AS (SELECT *, ${h} AS ${d(a.name)} FROM ${t})`), t = m, s[a.name] = A;
  });
  const i = e.unpivot;
  if (i) {
    const a = [i.label, i.value, i.key];
    if (new Set(a).size !== 3 || a.some(($) => !$ || s[$]))
      throw new S("measure axis columns collide with a column");
    const l = i.members.filter(($) => $.field !== null && $.field !== void 0);
    l.forEach(($) => {
      if (!s[$.field]) throw new S(`unknown column ${$.field}`);
    });
    const E = new Set(l.map(($) => s[$.field].family)), f = [...E].every(($) => $ === "integer" || $ === "floating" || $ === "decimal") ? { family: "floating", sqlType: "DOUBLE" } : E.size === 1 ? s[l[0].field] : { family: "string", sqlType: "VARCHAR" }, h = { family: "string", sqlType: "VARCHAR" }, m = i.members.map(($) => {
      const N = $.field === null || $.field === void 0, y = N ? `CAST(NULL AS ${f.sqlType})` : `CAST(${d($.field)} AS ${f.sqlType})`, L = i.dropNulls && !N ? ` WHERE ${d($.field)} IS NOT NULL` : "";
      return `SELECT *, ${M($.label, h)} AS ${d(i.label)}, ${y} AS ${d(i.value)}, CAST(${$.order} AS BIGINT) AS ${d(i.key)} FROM ${t}${L}`;
    });
    o.push(`__axis AS (${m.join(" UNION ALL ")})`), t = "__axis", s[i.label] = h, s[i.value] = f, s[i.key] = { family: "integer", sqlType: "BIGINT" };
  }
  const r = e.ragged;
  if (r) {
    r.fields.forEach((m) => {
      if (!s[m]) throw new S(`unknown column ${m}`);
    });
    const a = s[r.fields[0]], E = r.fields.every((m) => s[m].sqlType === a.sqlType) ? a : a.family === "integer" ? { family: "integer", sqlType: "BIGINT" } : a.family === "floating" ? { family: "floating", sqlType: "DOUBLE" } : a.family === "string" ? { family: "string", sqlType: "VARCHAR" } : (() => {
      throw new S("ragged hierarchy fields of different types");
    })(), A = r.fields.map((m) => {
      const $ = d(m), N = [`${$} IS NOT NULL`];
      if (s[m].family === "floating" && N.push(`NOT isnan(${$})`), !r.missing)
        s[m].family === "string" && N.push(`${$} <> ''`);
      else {
        const y = r.missing.filter((L) => L != null && !Number.isNaN(L));
        y.length && N.push(`${$} NOT IN (${y.map((L) => M(L, s[m])).join(", ")})`);
      }
      return `COALESCE(${N.join(" AND ")}, FALSE)`;
    }), f = A.map((m, $) => A.slice(0, $ + 1).map((N) => `CAST(${N} AS BIGINT)`).join(" + ")), h = [];
    r.fields.forEach((m, $) => {
      const N = $ + 1, y = r.fields.map((L, C) => `WHEN ${A[C]} AND ${f[C]} = ${N}`);
      h.push(`CASE ${y.map((L, C) => `${L} THEN CAST(${d(r.fields[C])} AS ${E.sqlType})`).join(" ")} END AS ${d(`__rag${N}`)}`), h.push(`CASE ${y.map((L, C) => `${L} THEN CAST(${C} AS BIGINT)`).join(" ")} END AS ${d(`__ragf${N}`)}`), s[`__rag${N}`] = E, s[`__ragf${N}`] = { family: "integer", sqlType: "BIGINT" };
    }), h.push(`${f[f.length - 1]} AS ${d("__ragn")}`), s.__ragn = { family: "integer", sqlType: "BIGINT" }, o.push(`__ragged AS (SELECT *, ${h.join(", ")} FROM ${t})`), t = "__ragged";
  }
  return { ctes: o, relation: t, columns: s };
}
function Ge(e, n) {
  const s = e.columns || [];
  if (!s.length) throw new S("column members without column dimensions");
  const o = te(e, n);
  s.forEach((l) => {
    if (!o.columns[l]) throw new S(`unknown column ${l}`);
  });
  const t = (e.filters || []).map((l) => V(l, o.columns)), i = s.map(d).join(", "), r = s.map((l) => `(${d(l)} IS NULL) ASC, ${d(l)} ASC`).join(", ");
  return `${o.ctes.length ? `WITH ${o.ctes.join(", ")} ` : ""}SELECT DISTINCT ${i} FROM ${o.relation}${t.length ? ` WHERE ${t.join(" AND ")}` : ""} ORDER BY ${r}`;
}
function Te(e, n) {
  if (n.family === "date") return `strftime(${e}, '%Y-%m-%d')`;
  const s = /WITH TIME ZONE|TIMESTAMPTZ/i.test(n.sqlType), o = s ? `make_timestamp(epoch_us(${e}))` : e, t = `strftime(${o}, '%Y-%m-%dT%H:%M:%S') || CASE WHEN microsecond(${o}) % 1000000 = 0 THEN '' ELSE strftime(${o}, '.%f') END` + (s ? " || '+00:00'" : "");
  return `CASE WHEN ${e} IS NULL THEN NULL ELSE ${t} END`;
}
function ke(e, n, s) {
  const o = te(e, n), i = Object.keys(n.columns).map((f) => {
    const h = d(f), m = n.columns[f];
    return m.family === "date" || m.family === "timestamp" ? `${Te(h, m)} AS ${h}` : h;
  }), r = s.map((f) => `(${e.rows.map((h, m) => `${d(h)} IS NOT DISTINCT FROM ${M(f[m], o.columns[h])}`).join(" AND ")})`), l = [...(e.filters || []).map((f) => V(f, o.columns)), `(${r.join(" OR ")})`].join(" AND "), E = o.ctes.length ? `WITH ${o.ctes.join(", ")} ` : "", A = e.rows.map(d).join(", ");
  return `${E}SELECT ${i.join(", ")} FROM ${o.relation} WHERE ${l} QUALIFY COUNT(*) OVER (PARTITION BY ${A}) = 1`;
}
function Pe(e, n) {
  var ce;
  const s = te(e, n), { columns: o } = s, t = e.rows, i = (c) => {
    if (!o[c]) throw new S(`unknown column ${c}`);
  };
  t.forEach(i), (e.columns || []).forEach(i);
  const r = [...s.ctes], a = (e.filters || []).map((c) => V(c, o));
  r.push(`__e0 AS (SELECT * FROM ${s.relation}${a.length ? ` WHERE ${a.join(" AND ")}` : ""})`);
  const l = /* @__PURE__ */ new Map();
  for (const c of e.measureFilters || []) {
    const p = `${c.level}:${c.cells ? 1 : 0}`;
    l.set(p, [...l.get(p) || [], c]);
  }
  const E = [];
  [...l.keys()].sort((c, p) => {
    const [u, _] = c.split(":").map(Number), [g, T] = p.split(":").map(Number);
    return u - g || _ - T;
  }).forEach((c) => {
    const p = l.get(c), [u, _] = c.split(":").map(Number), g = t.slice(0, u), T = _ ? [...g, ...e.columns || []] : g, w = new Set(p.map((D) => D.measure)), W = p.map((D) => {
      if (!Ae.has(D.op)) throw new S(`measure filter ${D.op}`);
      return D.value === null || D.value === void 0 ? "FALSE" : `${d(D.measure)} ${D.op} ${F(D.value, Me(e, D.measure, o))}`;
    }), R = `__mf${u}${_ ? "c" : ""}`, U = d(g[g.length - 1]), Y = e.ragged ? `(SELECT * FROM __e0 WHERE ${U} IS NOT NULL)` : "__e0";
    r.push(`${R} AS (SELECT * FROM (SELECT ${T.map(d).join(", ")}, ${Ee(e, o, w, T).join(", ")} FROM ${Y} GROUP BY ${T.map(d).join(", ")}) WHERE ${W.join(" AND ")})`);
    const $e = `EXISTS (SELECT 1 FROM ${R} g WHERE ${K("e", "g", T)})`;
    E.push(e.ragged ? `(e.${U} IS NULL OR ${$e})` : $e);
  }), r.push(`__e AS (SELECT * FROM __e0 e${E.length ? ` WHERE ${E.join(" AND ")}` : ""})`);
  const A = e.totals === "all_data" ? "__e0" : "__e", f = ve(e), h = We(e), m = {};
  h.forEach((c) => {
    const p = c.keys, u = [];
    if (e.ragged && p.length && u.push(`a.${d(p[p.length - 1])} IS NOT NULL`), e.totals === "all_data" && p.length && u.push(`EXISTS (SELECT 1 FROM __e v WHERE ${K("a", "v", p)})`), c.visibleParents) {
      const w = p.slice(0, -1), W = c.visibleParents.map((R) => `(${R.map((U, Y) => M(U, o[w[Y]])).join(", ")})`);
      r.push(`__vp${c.depth} (${w.map((R, U) => d(`k${U}`)).join(", ")}) AS (VALUES ${W.join(", ")})`), u.push(`EXISTS (SELECT 1 FROM __vp${c.depth} p WHERE ${w.map((R, U) => `a.${d(R)} IS NOT DISTINCT FROM p.${d(`k${U}`)}`).join(" AND ")})`);
    }
    if (e.subtotals !== "none")
      for (const w of e.collapsed ?? [])
        w.length > 0 && w.length < c.depth && u.push(`NOT (${Z(p.slice(0, w.length), w, o)})`);
    const _ = `SELECT ${[...p.map(d), ...Ee(e, o, void 0, p)].join(", ")} FROM ${A}${p.length ? ` GROUP BY ${p.map(d).join(", ")}` : ""}`, g = [
      ...t.map((w) => p.includes(w) ? `a.${d(w)}` : `CAST(NULL AS ${o[w].sqlType}) AS ${d(w)}`),
      ...f.map((w) => `a.${d(w)}`),
      `CAST(${c.depth} AS SMALLINT) AS ${I}`
    ], T = `__lvl${c.depth}`;
    m[c.depth] = T, r.push(`${T} AS (SELECT ${g.join(", ")} FROM (${_}) a${u.length ? ` WHERE ${u.join(" AND ")}` : ""})`);
  });
  const $ = [...t, ...f, I].map(d).join(", ");
  r.push(`__tree AS (${h.map((c) => `SELECT ${$} FROM ${m[c.depth]}`).join(" UNION ALL ")})`);
  const N = e.sort || [], y = new Set(e.measures.map((c) => c.alias)), L = [...new Set(N.filter((c) => !t.includes(c.field) && y.has(c.field)).map((c) => c.field))];
  let C = "__tree";
  if (L.length) {
    const c = [], p = [];
    for (let u = 1; u <= t.length; u++) {
      const _ = m[u];
      L.forEach((g) => {
        const T = d(`__sort${u}_${g}`);
        p.push(_ ? `s${u}.${d(g)} AS ${T}` : `NULL AS ${T}`);
      }), _ && c.push(`LEFT JOIN ${_} s${u} ON ${K("u", `s${u}`, t.slice(0, u))}`);
    }
    r.push(`__sorted AS (SELECT u.*, ${p.join(", ")} FROM __tree u ${c.join(" ")})`), C = "__sorted";
  }
  const k = N.map((c, p) => ({ s: c, n: p })).filter(({ s: c }) => Array.isArray(c.member));
  if (k.length) {
    const c = [], p = [];
    for (let u = 1; u <= t.length; u++) {
      const _ = t.slice(0, u).map(d).join(", "), g = k.map(({ s: T, n: w }) => {
        const W = e.measures.find((Y) => Y.alias === T.field);
        if (!W) throw new S(`cell sort on unknown measure ${T.field}`);
        const R = d(`__cell${u}_${w}`);
        p.push(`c${u}.${R} AS ${R}`);
        const U = Z(e.columns || [], T.member, o);
        return `${q(e, W, U, o, t.slice(0, u), T.member)} AS ${R}`;
      });
      c.push(`LEFT JOIN (SELECT ${_}, ${g.join(", ")} FROM ${A} GROUP BY ${_}) c${u} ON ${K("t", `c${u}`, t.slice(0, u))}`);
    }
    r.push(`__cells AS (SELECT t.*, ${p.join(", ")} FROM ${C} t ${c.join(" ")})`), C = "__cells";
  }
  const x = N.filter((c) => t.includes(c.field) && typeof c.semantic == "string");
  if (x.length) {
    const c = x.map((p) => `${xe(`t.${d(p.field)}`)} AS ${d(`__key${t.indexOf(p.field) + 1}`)}`);
    r.push(`__semantic AS (SELECT t.*, ${c.join(", ")} FROM ${C} t)`), C = "__semantic";
  }
  const P = N.filter((c) => t.includes(c.field) && typeof c.by == "string");
  if (P.length) {
    const c = [], p = [];
    P.forEach((u) => {
      const _ = t.indexOf(u.field) + 1, g = t.slice(0, _).map(d).join(", "), T = d(`__key${_}`);
      p.push(`k${_}.${T} AS ${T}`), c.push(`LEFT JOIN (SELECT ${g}, MIN(${d(u.by)}) AS ${T} FROM ${A} GROUP BY ${g}) k${_} ON ${K("t", `k${_}`, t.slice(0, _))}`);
    }), r.push(`__keyed AS (SELECT t.*, ${p.join(", ")} FROM ${C} t ${c.join(" ")})`), C = "__keyed";
  }
  const b = [];
  if (e.subtotals === "none") {
    const c = t.length;
    b.push(`(CASE WHEN ${I} = 0 THEN 1 ELSE 0 END) ASC`);
    const p = /* @__PURE__ */ new Set();
    N.forEach((u, _) => {
      let g;
      !t.includes(u.field) && Array.isArray(u.member) ? g = d(`__cell${c}_${_}`) : t.includes(u.field) ? typeof u.by == "string" || typeof u.semantic == "string" ? g = d(`__key${t.indexOf(u.field) + 1}`) : (g = d(u.field), u.absolute || p.add(u.field)) : g = d(`__sort${c}_${u.field}`), u.absolute && (g = `abs(${g})`), b.push(`(${g} IS NULL) ${u.nullsFirst ? "DESC" : "ASC"}`, `${g} ${u.desc ? "DESC" : "ASC"}`);
    }), t.forEach((u) => {
      p.has(u) || b.push(`(${d(u)} IS NULL) ASC`, `${d(u)} ASC`);
    });
  }
  e.subtotals !== "none" && t.forEach((c, p) => {
    const u = p + 1;
    b.push(`(CASE WHEN ${I} >= ${u} THEN 1 ELSE 0 END) ${e.subtotals === "after" ? "DESC" : "ASC"}`);
    let _ = !1;
    N.forEach((g, T) => {
      let w;
      if (!t.includes(g.field) && Array.isArray(g.member)) w = d(`__cell${u}_${T}`);
      else if (!t.includes(g.field)) w = d(`__sort${u}_${g.field}`);
      else if (g.field === c && (typeof g.by == "string" || typeof g.semantic == "string")) w = d(`__key${u}`);
      else if (g.field === c)
        w = d(c), _ = !0;
      else return;
      g.absolute && (w = `abs(${w})`), b.push(`(${w} IS NULL) ${g.nullsFirst ? "DESC" : "ASC"}`, `${w} ${g.desc ? "DESC" : "ASC"}`);
    }), _ || b.push(`(${d(c)} IS NULL) ASC`, `${d(c)} ASC`);
  });
  const B = e.derived || [], H = [...t.map((c) => {
    const p = d(c), u = n.columns[c];
    return u && (u.family === "date" || u.family === "timestamp") ? `${Te(p, u)} AS ${p}` : p;
  }), ...[...He(e), I].map(d)].join(", "), v = e.window || {};
  if (v.parent !== void 0 && v.parent !== null) throw new S("a children window");
  const ne = Number(v.offset || 0), Q = v.limit === null || v.limit === void 0 ? null : Number(v.limit), oe = `${Q !== null ? ` LIMIT ${Q}` : ""}${ne || Q !== null ? ` OFFSET ${ne}` : ""}`, se = b.length ? b.join(", ") : "1";
  if (!B.length) {
    if ((ce = e.resultFilters) != null && ce.length) throw new S("result filters require a derived measure");
    return `WITH ${r.join(`,
`)}
SELECT ${H} FROM ${C} ORDER BY ${se}${oe}`;
  }
  const Oe = t.map((c, p) => `CASE WHEN ${I} > ${p + 1} THEN ${d(c)} ELSE NULL END AS ${d(`__p${p}`)}`);
  r.push(`__ordered AS (SELECT *, ROW_NUMBER() OVER (ORDER BY ${se}) AS __ord, ${[...Oe, "0 AS __one"].join(", ")} FROM ${C})`);
  const ie = [...new Set(B.filter((c) => c.func === "percent_of_total").map((c) => c.of))];
  let re = "__ordered o";
  ie.length && (r.push(`__gt AS (SELECT ${ie.map((c) => `${d(c)} AS ${d(`__gt_${c}`)}`).join(", ")} FROM __ordered WHERE ${I} = 0)`), re = "__ordered o CROSS JOIN __gt");
  const ae = [I, ...t.map((c, p) => d(`__p${p}`))].join(", "), Ie = B.map((c) => {
    const p = d(c.of);
    switch (c.func) {
      case "ratio": {
        const u = d(String(c.of2)), _ = c.nullValue === null || c.nullValue === void 0 ? "CAST(NULL AS DOUBLE)" : `CAST(${c.nullValue} AS DOUBLE)`;
        return `CASE WHEN ${u} IS NULL OR ${u} = 0 THEN ${_} ELSE CAST(${p} AS DOUBLE) / CAST(${u} AS DOUBLE) END`;
      }
      case "percent_of_total": {
        const u = d(`__gt_${c.of}`);
        return `CASE WHEN ${u} IS NULL OR ${u} = 0 THEN CAST(NULL AS DOUBLE) ELSE CAST(${p} AS DOUBLE) / CAST(${u} AS DOUBLE) END`;
      }
      case "percent_of_parent": {
        const u = [
          `p.${I} = o.${I} - 1`,
          ...t.map((_, g) => `p.${d(_)} IS NOT DISTINCT FROM o.${d(`__p${g}`)}`)
        ].join(" AND ");
        return `CAST(${p} AS DOUBLE) / NULLIF(CAST((SELECT p.${p} FROM __ordered p WHERE ${u}) AS DOUBLE), 0)`;
      }
      case "rank":
      case "dense_rank": {
        const u = c.func === "rank" ? "RANK" : "DENSE_RANK", _ = c.desc === !1 ? "ASC" : "DESC";
        return `CASE WHEN ${p} IS NULL THEN NULL ELSE CAST(${u}() OVER (PARTITION BY ${ae} ORDER BY (${p} IS NULL) ASC, ${p} ${_}) AS BIGINT) END`;
      }
      case "cumulative":
      case "moving_avg": {
        const [u, _] = c.frame ? [c.frame[0], c.frame[1]] : [null, 0], g = `ROWS BETWEEN ${pe(u, !0)} AND ${pe(_, !1)}`;
        return `${c.func === "cumulative" ? `SUM(${p})` : `AVG(CAST(${p} AS DOUBLE))`} OVER (PARTITION BY ${ae} ORDER BY __ord ${g})`;
      }
      default:
        throw new S(`derived measure ${c.func}`);
    }
  });
  r.push(`__derived AS (SELECT o.*, ${B.map((c, p) => `${Ie[p]} AS ${d(c.alias)}`).join(", ")} FROM ${re})`);
  const le = (e.resultFilters || []).map(({ field: c, op: p, value: u }) => {
    if (!t.length || !["=", "!=", "<", "<=", ">", ">="].includes(p) || typeof u != "number" || !Number.isFinite(u) || Math.abs(u) > Number.MAX_SAFE_INTEGER)
      throw new S("invalid result filter");
    return `${d(c)} ${p === "!=" ? "<>" : p} ${F(u, void 0)}`;
  }), be = le.length ? ` WHERE ${I} <> ${t.length} OR (${le.join(" AND ")})` : "";
  return `WITH ${r.join(`,
`)}
SELECT ${H} FROM __derived${be} ORDER BY __ord${oe}`;
}
const Ye = {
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
}, Ke = {
  rank: "rank",
  dense_rank: "dense_rank",
  cumulative: "cumulative",
  running_avg: "moving_avg",
  moving_avg: "moving_avg",
  percent_of_total: "percent_of_total",
  percent_of_grand_total: "percent_of_total",
  percent_of_parent: "percent_of_parent"
}, Ve = {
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
}, Je = "__null__";
function qe(e) {
  if (!Number.isFinite(e)) throw new S("non-finite float in a path");
  if (e === 0) return Object.is(e, -0) ? "-0.0" : "0.0";
  const [n, s] = e.toExponential().split("e"), o = Number(s), t = n.startsWith("-"), i = n.replace("-", "").replace(".", "");
  let r;
  if (o >= -4 && o < 16)
    if (o >= 0) {
      const a = i.slice(0, o + 1).padEnd(o + 1, "0"), l = i.slice(o + 1);
      r = `${a}.${l || "0"}`;
    } else
      r = `0.${"0".repeat(-o - 1)}${i}`;
  else {
    const a = i.length > 1 ? `${i[0]}.${i.slice(1)}` : i, l = Math.abs(o) < 10 ? `0${Math.abs(o)}` : String(Math.abs(o));
    r = `${a}e${o < 0 ? "-" : "+"}${l}`;
  }
  return t ? `-${r}` : r;
}
function ze(e, n) {
  let s, o;
  if (e == null)
    s = "none", o = null;
  else if (typeof e == "boolean")
    s = "bool", o = e;
  else if (typeof e == "bigint")
    s = "int", o = e.toString();
  else if (typeof e == "number")
    n === "integer" ? (s = "int", o = String(Math.trunc(e))) : (s = "float", o = qe(e));
  else if (typeof e == "string")
    s = n === "date" ? "date" : n === "timestamp" ? "datetime" : "str", o = e;
  else
    throw new S(`path value of type ${typeof e}`);
  return `{"type":${JSON.stringify(s)},"value":${JSON.stringify(o)},"version":1}`;
}
function Le(e, n) {
  return `[${e.map((s, o) => JSON.stringify(ze(s, n[o]))).join(",")}]`;
}
function J(e, n, s) {
  if (e == null || e === Je) return null;
  if (n.family === "integer" || n.family === "floating" || n.family === "decimal") {
    if (typeof e == "number") return e;
    const o = typeof e == "string" && e.trim() !== "" ? Number(e) : NaN;
    if (!Number.isFinite(o)) throw new S(`${s}: non-numeric value for a numeric column`);
    if (n.family === "integer" && !Number.isInteger(o)) throw new S(`${s}: fractional value for an integer column`);
    return o;
  }
  if (n.family === "string") {
    if (typeof e != "string") throw new S(`${s}: non-text value for a text column`);
    return e;
  }
  if ((n.family === "date" || n.family === "timestamp") && typeof e == "string" || n.family === "boolean" && typeof e == "boolean") return e;
  throw new S(`${s}: ${n.family} column`);
}
function Xe(e, n, s) {
  const o = String(n.type || "").trim().toLowerCase(), t = n.caseSensitive !== !1;
  if (o === "empty" || o === "blank" || o === "not_empty" || o === "not_blank") {
    if (s.family !== "string") throw new S(`${o} on a ${s.family} column`);
    const a = { op: "or", conditions: [{ field: e, op: "is_null" }, { field: e, op: "=", value: "" }] };
    return o.startsWith("not") ? { op: "and", conditions: [{ field: e, op: "is_not_null" }, { field: e, op: "!=", value: "" }] } : a;
  }
  const i = Ve[o];
  if (!i) throw new S(`filter clause ${o}`);
  if (i === "is_null" || i === "is_not_null") return { field: e, op: i };
  if (i === "in" || i === "not_in") {
    const a = (Array.isArray(n.values) ? n.values : Array.isArray(n.value) ? n.value : [n.value]).map((l) => J(l, s, `filter ${e}`));
    return { field: e, op: i, value: a };
  }
  if (i === "between") {
    const a = Array.isArray(n.values) ? n.values : Array.isArray(n.value) ? n.value : [];
    if (a.length !== 2) throw new S("between needs two values");
    return { field: e, op: i, value: a.map((l) => J(l, s, `filter ${e}`)) };
  }
  if (i === "contains" || i === "not_contains" || i === "starts_with" || i === "ends_with") {
    if (s.family !== "string" || typeof n.value != "string") throw new S(`${i} on a non-text value`);
    return { field: e, op: i, value: n.value, caseSensitive: t };
  }
  const r = J(n.value, s, `filter ${e}`);
  if (r === null) throw new S(`comparison ${i} with NULL on ${e}`);
  return { field: e, op: i, value: r, ...s.family === "string" ? { caseSensitive: t } : {} };
}
function Qe(e, n) {
  const s = n[e.field];
  if (!s) throw new S(`filter on unknown column ${e.field}`);
  const o = e.clauses.map((t) => Xe(e.field, t, s));
  if (o.length === 0) throw new S("empty filter");
  return o.length === 1 ? o[0] : { op: e.operator === "OR" ? "or" : "and", conditions: o };
}
function he(e, n, s) {
  const o = Ye[String(e.agg || "").toLowerCase()];
  if (!o) throw new S(`aggregation ${e.agg}`);
  if (!s[e.field]) throw new S(`measure on unknown column ${e.field}`);
  const t = { alias: n, agg: o, field: e.field };
  if (o === "weighted_avg") {
    if (!e.weightField || !s[e.weightField]) throw new S("weighted_avg without a known weight");
    t.weight = e.weightField;
  }
  if (o === "first" || o === "last") {
    if (!e.orderBy || !s[e.orderBy]) throw new S(`${o} without a known order field`);
    t.orderBy = e.orderBy;
  }
  if (o === "array_agg" && e.orderBy) {
    if (!s[e.orderBy]) throw new S("array_agg over an unknown order field");
    t.orderBy = e.orderBy;
  }
  if (o === "percentile") {
    const i = e.percentile === void 0 ? 0.5 : Number(e.percentile);
    if (!(i >= 0 && i <= 1)) throw new S("percentile outside [0, 1]");
    t.q = i;
  }
  return t;
}
function Ze(e, n, s) {
  const o = e.length === 1 ? Ne(e[0]) : void 0, t = o ?? e;
  return !t.length || t.length >= n.length ? [] : t.map((i, r) => {
    const a = s[n[r]];
    if (!o && i === "null") throw new S('ambiguous "null" label in an expanded path (send rowKey)');
    return o && a.family === "string" ? i : J(i, a, "expanded path");
  });
}
function Ce(e, n) {
  if (e.kind !== "data" && e.kind !== "export") throw new S(`request kind ${e.kind}`);
  if (e.viewMode !== "pivot") throw new S(`view mode ${e.viewMode}`);
  if (e.layoutMode === "tabular") throw new S("tabular layout");
  if (e.showSubtotalFooters) throw new S("subtotal footers");
  if (e.groupAllowUnbalanced) throw new S("unbalanced grouping");
  if (e.customDimensions.length) throw new S("custom dimensions");
  if (e.measureAxis.placement === "rows") throw new S("measures on rows");
  const s = e.sortOptions || {};
  if (s.nulls && s.nulls !== "last" || s.columnSortBy || Object.values(s.fieldOptions || {}).some((f) => f && (f.sortType || f.sortKeyField || f.absoluteSort)) || Object.values(s.columnOptions || {}).some((f) => f && (f.sortType || f.sortKeyField || f.absoluteSort)))
    throw new S("sort options");
  e.rowFields.forEach((f) => {
    if (!n[f]) throw new S(`row field ${f}`);
  }), e.colFields.forEach((f) => {
    if (!n[f]) throw new S(`column field ${f}`);
  });
  const o = [], t = [];
  for (const f of e.valConfigs) {
    if (f.agg === "formula" || f.formula) throw new S("formula measures");
    const h = f.id || `${f.field}_${f.agg}`, m = f.windowFn ? Ke[String(f.windowFn).toLowerCase()] : void 0;
    if (f.windowFn && !m) throw new S(`window function ${f.windowFn}`);
    if (m) {
      if (e.colFields.length) throw new S("window measures with column pivot");
      o.push(he(f, `__base_${h}`, n)), t.push({ alias: h, func: m, of: `__base_${h}` });
    } else
      o.push(he(f, h, n));
  }
  if (!o.length) throw new S("no measures");
  const i = new Set(o.map((f) => f.alias)), r = [];
  for (const f of e.sorting) {
    if (f.sortType || f.sortKeyField) throw new S("sort type");
    if (e.rowFields.includes(f.id) || i.has(f.id)) {
      if (i.has(f.id) && e.colFields.length) throw new S("measure sort with column pivot");
      r.push({ field: f.id, desc: !!f.desc, ...f.absoluteSort ? { absolute: !0 } : {} });
    } else
      throw new S(`sort by ${f.id}`);
  }
  if (e.expandedAmbiguous) throw new S("expanded path with an empty or NULL member (send rowKey)");
  const a = (f) => f.map((h) => Ze(h, e.rowFields, n)).filter((h) => h.length > 0), l = e.expandedAll ? null : a(e.expandedPaths), E = e.expandedAll ? a(e.collapsedPaths) : [];
  return { query: {
    dataset: e.table,
    rows: [...e.rowFields],
    measures: o,
    filters: e.filters.map((f) => Qe(f, n)),
    sort: r,
    totals: "visible",
    expanded: l,
    ...E != null && E.length ? { collapsed: E } : {},
    columns: [...e.colFields],
    columnMembers: [],
    derived: t
  }, families: e.rowFields.map((f) => n[f].family) };
}
function et(e) {
  return e.map((n) => n == null ? "null" : String(n)).join("_");
}
function G(e) {
  if (typeof e == "bigint") {
    const n = Number(e);
    if (!Number.isSafeInteger(n)) throw new S("integer result beyond 2^53", !1);
    return n;
  }
  return e;
}
function tt(e) {
  return e.map((n) => n == null ? "" : String(n)).join("|||");
}
function nt(e, n) {
  return n === "timestamp" && typeof e == "string" ? e.replace("T", " ") : e;
}
function ot(e, n, s) {
  const { query: o, families: t } = n, i = o.rows, r = o.columnMembers || [], a = r.map(et);
  if (new Set(a).size !== a.length) throw new S("ambiguous pivot column labels");
  const l = e.valConfigs.map((m) => m.id || `${m.field}_${m.agg}`), E = e.expandedAll ? null : new Set(e.expandedPaths.map((m) => m.join("|||"))), A = new Set(e.collapsedPaths.map((m) => m.join("|||"))), f = [];
  let h = null;
  for (const m of s) {
    const $ = Number(G(m[I])), N = i.slice(0, $).map((O) => G(m[O])), y = {};
    if (r.length ? (r.forEach((O, H) => o.measures.forEach((v) => {
      y[`${a[H]}_${v.alias}`] = G(m[X(H, v.alias)]);
    })), o.measures.forEach((O) => {
      y[`__RowTotal__${O.alias}`] = G(m[O.alias]);
    })) : l.forEach((O) => {
      y[O] = G(m[O]);
    }), $ === 0) {
      i.length === 0 && f.push({ ...y, _id: "All", _path: "All", _rowKey: "[]", depth: 0, _has_children: !1, _is_expanded: !1 }), h = {
        ...y,
        _id: "Grand Total",
        _path: "__grand_total__",
        _rowKey: "[]",
        depth: 0,
        _isTotal: !0,
        __isGrandTotal__: !0,
        _has_children: !1,
        _is_expanded: !1,
        ...i.length ? { [i[0]]: "Grand Total" } : {}
      };
      continue;
    }
    const L = N.map((O, H) => nt(O, t[H])), C = tt(L), k = $ < i.length, x = L[$ - 1], P = Re(N.map((O) => O == null ? null : String(O))), b = Ne(P) ? P : C, B = {
      ...y,
      _id: x == null ? "null" : String(x),
      _path: C,
      _rowKey: Le(N, t),
      _pathFields: i.slice(0, $),
      depth: $ - 1,
      _has_children: k,
      _is_expanded: k && (E === null ? !A.has(b) : E.has(b))
    };
    i.slice(0, $).forEach((O, H) => {
      B[O] = N[H];
    }), f.push(B);
  }
  return e.includeGrandTotal || e.showGrandTotal || (h = null), { rows: f, grandTotalRow: h, colCombinations: a };
}
function z(e) {
  const n = e;
  if (!n || typeof n.toArray != "function") throw new S("connection returned no Arrow table");
  return n.toArray().map((s) => {
    const o = s;
    return typeof o.toJSON == "function" ? o.toJSON() : s;
  });
}
const st = [
  [/^(VARCHAR|TEXT|STRING|CHAR|BPCHAR)/, "string"],
  [/^(TINYINT|SMALLINT|INTEGER|BIGINT|HUGEINT|UTINYINT|USMALLINT|UINTEGER|UBIGINT|INT)/, "integer"],
  [/^(FLOAT|DOUBLE|REAL)/, "floating"],
  [/^DECIMAL/, "decimal"],
  [/^BOOL/, "boolean"],
  [/^DATE$/, "date"],
  [/^TIMESTAMP/, "timestamp"]
];
function it(e) {
  const n = e.toUpperCase(), s = st.find(([o]) => o.test(n));
  return s ? s[1] : "other";
}
async function ye(e, n) {
  const s = z(await e.query(`DESCRIBE ${'"' + n.replace(/"/g, '""') + '"'}`)), o = {};
  for (const t of s) {
    const i = String(t.column_type);
    o[String(t.column_name)] = { sqlType: i, family: it(i) };
  }
  return o;
}
async function at(e, n, s) {
  const o = await ye(n, s), t = Ce(e, o), i = { table: s, columns: o };
  if (t.query.columns && t.query.columns.length) {
    const a = z(await n.query(Ge(t.query, i)));
    t.query.columnMembers = a.map((l) => (t.query.columns || []).map((E) => G(l[E])));
  }
  const r = Pe(t.query, i);
  return { ...ot(e, t, z(await n.query(r))), sql: r };
}
async function lt(e, n, s) {
  const o = s.filter((l) => !l._isTotal && !l._has_children && typeof l._rowKey == "string" && Array.isArray(l._pathFields) && l._pathFields.length === e.rowFields.length), t = /* @__PURE__ */ new Map();
  if (!e.rowFields.length || !o.length) return t;
  const i = await ye(n, e.table), { query: r, families: a } = Ce(e, i);
  for (let l = 0; l < o.length; l += 64) {
    const E = o.slice(l, l + 64).map((f) => r.rows.map((h) => f[h])), A = ke(r, { table: e.table, columns: i }, E);
    for (const f of z(await n.query(A))) {
      const h = Object.fromEntries(Object.entries(f).map(([$, N]) => typeof N == "bigint" ? [$, Number.isSafeInteger(Number(N)) ? Number(N) : String(N)] : [$, N])), m = Le(r.rows.map(($) => h[$]), a);
      t.set(m, h);
    }
  }
  return t;
}
export {
  S as EmitterUnsupported,
  Le as canonicalPath,
  ze as canonicalScalar,
  ye as describeColumns,
  it as familyOf,
  Ce as planToQuery,
  qe as pythonFloatRepr,
  lt as readClientSourceRows,
  at as runClientCore,
  ot as shapeRows
};
